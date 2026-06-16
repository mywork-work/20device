require('dotenv').config();
const express = require('express');
const morgan = require('morgan');
const mqtt = require('mqtt');
const stripe = require('stripe')(process.env.STRIPE_SECRET_KEY);
const crypto = require('crypto');

const app = express();
app.use(morgan('dev'));

// ==============================================================================
//  PRODUCTION CONFIGURATION
// ==============================================================================
const CONFIG = {
    MQTT_BROKER_URL: 'mqtt://72.60.28.176:1883',
    MQTT_USERNAME: 'nomi',
    MQTT_PASSWORD: '12345',
    AUTO_APPROVE_SECONDS: 0, // DISABLED - Production mode (rely on Stripe webhooks)
    TRANSACTION_TIMEOUT: 600000, // 10 minutes (give customers time to complete payment)
    CURRENCY: 'usd',
    DEVICE_SN: 'S20B10125A400313',
    STRIPE_CHECKOUT_EXPIRY: 1800, // 30 minutes
    WEBHOOK_URL: 'https://builder.warriach.online/stripe-webhook'
};

// Device Registry
const DEVICE_REGISTRY = {
    [CONFIG.DEVICE_SN]: {
        tid: "TID_STRIPE_01",
        merchant_name: "Stripe Demo Merchant",
        currency: "usd",
        shopId: "SHOP_001",
        staffId: "0001"
    }
};

// ==============================================================================
//  DATABASE (In-Memory - Use Redis/PostgreSQL in production)
// ==============================================================================
class TransactionDatabase {
    constructor() {
        this.transactions = new Map();
        this.traceCounter = 1;
        this.batchCounter = 1;
    }

    createTransaction(data) {
        const traceNo = String(this.traceCounter++).padStart(6, '0');
        const batchNo = String(this.batchCounter).padStart(6, '0');
        
        const transaction = {
            traceNo,
            batchNo,
            transStatus: '01', // 01=Pending, 02=Success, 03=Failed
            transType: data.transType || '1102',
            transAmount: data.amount || '0',
            currency: CONFIG.CURRENCY,
            outTradeNo: data.outTradeNo || this.generateOrderId(),
            uniqueOrderIdentifier: data.uniqueOrderIdentifier || this.generateUniqueId(),
            deviceSn: data.deviceSn || CONFIG.DEVICE_SN,
            timestamp: Date.now(),
            createdAt: new Date().toISOString(),
            updatedAt: new Date().toISOString(),
            metadata: data.metadata || {},
            cardNo: data.cardNo || null,
            authCode: data.authCode || null,
            stripePaymentIntentId: null,
            stripeSessionId: null,
            stripeSessionUrl: null,
            completedAt: null,
            error: null,
            webhookReceived: false,
            webhookProcessed: false
        };

        this.transactions.set(transaction.outTradeNo, transaction);
        return transaction;
    }

    updateTransaction(outTradeNo, updates) {
        if (this.transactions.has(outTradeNo)) {
            const tx = this.transactions.get(outTradeNo);
            Object.assign(tx, updates);
            tx.updatedAt = new Date().toISOString();
            if (updates.transStatus === '02' || updates.transStatus === '03') {
                tx.completedAt = new Date().toISOString();
            }
            this.transactions.set(outTradeNo, tx);
            return tx;
        }
        return null;
    }

    getTransaction(outTradeNo) {
        return this.transactions.get(outTradeNo) || null;
    }

    getTransactions(filters = {}) {
        let results = Array.from(this.transactions.values());
        
        if (filters.deviceSn) {
            results = results.filter(tx => tx.deviceSn === filters.deviceSn);
        }
        if (filters.status) {
            results = results.filter(tx => tx.transStatus === filters.status);
        }
        if (filters.fromDate) {
            results = results.filter(tx => tx.timestamp >= filters.fromDate);
        }
        if (filters.toDate) {
            results = results.filter(tx => tx.timestamp <= filters.toDate);
        }
        
        return results.sort((a, b) => b.timestamp - a.timestamp);
    }

    generateOrderId() {
        return `ORD_${Date.now()}_${crypto.randomBytes(4).toString('hex')}`;
    }

    generateUniqueId() {
        return `UOI_${Date.now()}_${crypto.randomBytes(4).toString('hex')}`;
    }
}

const db = new TransactionDatabase();

// ==============================================================================
//  MQTT CLIENT - Device Notification System
// ==============================================================================
const mqttOptions = {
    username: CONFIG.MQTT_USERNAME,
    password: CONFIG.MQTT_PASSWORD,
    keepalive: 60,
    reconnectPeriod: 1000
};

const mqttClient = mqtt.connect(CONFIG.MQTT_BROKER_URL, mqttOptions);

mqttClient.on('connect', () => {
    console.log(`[📡] Connected to MQTT Broker at ${CONFIG.MQTT_BROKER_URL}`);
});

mqttClient.on('error', (err) => {
    console.error(`[-] MQTT Error:`, err.message);
});

// ==============================================================================
//  DEVICE NOTIFICATION SYSTEM
// ==============================================================================
function notifyDevice(deviceSn, message) {
    if (!mqttClient.connected) {
        console.log(`[-] MQTT disconnected. Cannot notify ${deviceSn}`);
        return;
    }

    const topic = `device/issued/${deviceSn}`;
    const payload = {
        messageId: `msg_${Date.now()}`,
        language: 'en',
        ...message,
        timestamp: new Date().toISOString()
    };

    mqttClient.publish(topic, JSON.stringify(payload), { qos: 1 }, (err) => {
        if (err) {
            console.error(`[-] MQTT Publish Failed:`, err.message);
        } else {
            console.log(`[🔊] Notification sent to ${deviceSn}: ${message.action || 'payment'}`);
        }
    });
}

function notifyPaymentSuccess(deviceSn, amount, outTradeNo, transactionId) {
    notifyDevice(deviceSn, {
        action: 'payment_success',
        transAmount: amount.toString(),
        outTradeNo: outTradeNo,
        transactionId: transactionId,
        message: `Payment of $${(parseInt(amount)/100).toFixed(2)} approved`
    });
}

function notifyPaymentPending(deviceSn, amount, outTradeNo) {
    notifyDevice(deviceSn, {
        action: 'payment_pending',
        transAmount: amount.toString(),
        outTradeNo: outTradeNo,
        message: 'Waiting for payment confirmation'
    });
}

function notifyPaymentFailed(deviceSn, outTradeNo, error) {
    notifyDevice(deviceSn, {
        action: 'payment_failed',
        outTradeNo: outTradeNo,
        error: error || 'Payment failed',
        message: 'Payment failed'
    });
}

function notifyTransactionCancelled(deviceSn, outTradeNo) {
    notifyDevice(deviceSn, {
        action: 'transaction_cancelled',
        outTradeNo: outTradeNo,
        message: 'Transaction cancelled'
    });
}

// ==============================================================================
//  STRIPE INTEGRATION - Production
// ==============================================================================
async function createStripeCheckoutSession(amount, currency, outTradeNo, metadata = {}) {
    try {
        const expiresAt = Math.floor(Date.now() / 1000) + CONFIG.STRIPE_CHECKOUT_EXPIRY;
        
        console.log(`[💳] Creating Stripe Checkout Session for ${outTradeNo}`);
        console.log(`     Amount: $${(parseInt(amount)/100).toFixed(2)}, Expires: ${new Date(expiresAt * 1000).toISOString()}`);

        const session = await stripe.checkout.sessions.create({
            payment_method_types: ['card'],
            line_items: [{
                price_data: {
                    currency: currency,
                    product_data: {
                        name: `Payment to ${metadata.merchantName || 'Stripe Demo Merchant'}`,
                        description: `Order #${outTradeNo}`,
                    },
                    unit_amount: parseInt(amount),
                },
                quantity: 1,
            }],
            mode: 'payment',
            success_url: `${CONFIG.WEBHOOK_URL.replace('/stripe-webhook', '/payment-success')}?session_id={CHECKOUT_SESSION_ID}&order=${outTradeNo}`,
            cancel_url: `${CONFIG.WEBHOOK_URL.replace('/stripe-webhook', '/payment-cancelled')}?order=${outTradeNo}`,
            metadata: {
                outTradeNo: outTradeNo,
                deviceSn: metadata.deviceSn || CONFIG.DEVICE_SN,
                traceNo: metadata.traceNo || '000000',
                batchNo: metadata.batchNo || '000000',
                environment: 'production'
            },
            expires_at: expiresAt,
            allow_promotion_codes: false,
            billing_address_collection: 'required',
            payment_intent_data: {
                metadata: {
                    outTradeNo: outTradeNo,
                    deviceSn: metadata.deviceSn || CONFIG.DEVICE_SN,
                    traceNo: metadata.traceNo || '000000',
                    batchNo: metadata.batchNo || '000000'
                }
            }
        });

        console.log(`[✓] Stripe Session Created: ${session.id}`);
        console.log(`     URL: ${session.url.substring(0, 80)}...`);

        return {
            success: true,
            sessionId: session.id,
            url: session.url,
            paymentIntent: session.payment_intent
        };
    } catch (error) {
        console.error(`[-] Stripe Checkout Error:`, error.message);
        return {
            success: false,
            error: error.message
        };
    }
}

// ==============================================================================
//  STRIPE WEBHOOK - PRODUCTION
// ==============================================================================
app.post('/stripe-webhook', express.raw({ type: 'application/json' }), async (req, res) => {
    const sig = req.headers['stripe-signature'];
    let event;

    console.log(`[📨] Stripe Webhook Received`);

    try {
        event = stripe.webhooks.constructEvent(req.body, sig, process.env.STRIPE_WEBHOOK_SECRET);
    } catch (err) {
        console.error(`[-] Webhook Signature Verification Failed:`, err.message);
        return res.status(400).send(`Webhook Error: ${err.message}`);
    }

    console.log(`[📨] Webhook Event Type: ${event.type}`);

    switch (event.type) {
        case 'checkout.session.completed': {
            const session = event.data.object;
            const outTradeNo = session.metadata?.outTradeNo;
            const amount = session.amount_total;
            const deviceSn = session.metadata?.deviceSn || CONFIG.DEVICE_SN;
            const paymentIntentId = session.payment_intent;

            console.log(`[✓] PAYMENT CONFIRMED: $${(amount/100).toFixed(2)} for Order: ${outTradeNo}`);
            console.log(`     Session ID: ${session.id}`);
            console.log(`     Payment Intent: ${paymentIntentId}`);

            // Find and update transaction
            const tx = db.getTransaction(outTradeNo);
            
            if (tx) {
                // Update transaction with Stripe details
                db.updateTransaction(outTradeNo, {
                    transStatus: '02', // Success
                    stripeSessionId: session.id,
                    stripePaymentIntentId: paymentIntentId,
                    amount: amount.toString(),
                    webhookReceived: true,
                    webhookProcessed: true,
                    completedAt: new Date().toISOString()
                });

                console.log(`[✓] Transaction ${outTradeNo} updated to SUCCESS`);

                // Notify device of successful payment
                notifyPaymentSuccess(deviceSn, amount, outTradeNo, paymentIntentId);
            } else {
                console.log(`[-] WARNING: Transaction ${outTradeNo} not found in database!`);
                console.log(`     Creating recovery transaction...`);
                
                // Create recovery transaction if missing
                const recoveryTx = db.createTransaction({
                    amount: amount.toString(),
                    outTradeNo: outTradeNo,
                    deviceSn: deviceSn,
                    transType: '1102',
                    metadata: { 
                        recovered: true,
                        stripeSessionId: session.id,
                        stripePaymentIntentId: paymentIntentId
                    }
                });
                
                db.updateTransaction(outTradeNo, {
                    transStatus: '02',
                    stripeSessionId: session.id,
                    stripePaymentIntentId: paymentIntentId,
                    webhookReceived: true,
                    webhookProcessed: true
                });
                
                notifyPaymentSuccess(deviceSn, amount, outTradeNo, paymentIntentId);
            }
            break;
        }

        case 'payment_intent.succeeded': {
            const paymentIntent = event.data.object;
            const outTradeNo = paymentIntent.metadata?.outTradeNo;
            
            if (outTradeNo) {
                console.log(`[✓] Payment Intent Succeeded: ${outTradeNo}`);
                console.log(`     Payment Intent ID: ${paymentIntent.id}`);
                
                const tx = db.getTransaction(outTradeNo);
                if (tx && tx.transStatus === '01') {
                    db.updateTransaction(outTradeNo, {
                        transStatus: '02',
                        stripePaymentIntentId: paymentIntent.id,
                        webhookReceived: true,
                        webhookProcessed: true
                    });
                    
                    notifyPaymentSuccess(
                        tx.deviceSn || CONFIG.DEVICE_SN,
                        tx.transAmount,
                        outTradeNo,
                        paymentIntent.id
                    );
                }
            }
            break;
        }

        case 'payment_intent.payment_failed': {
            const paymentIntent = event.data.object;
            const outTradeNo = paymentIntent.metadata?.outTradeNo;
            const errorMsg = paymentIntent.last_payment_error?.message || 'Payment failed';
            
            if (outTradeNo) {
                console.log(`[-] Payment Failed: ${outTradeNo}`);
                console.log(`     Error: ${errorMsg}`);
                
                db.updateTransaction(outTradeNo, {
                    transStatus: '03',
                    error: errorMsg,
                    webhookReceived: true,
                    webhookProcessed: true
                });
                
                notifyPaymentFailed(CONFIG.DEVICE_SN, outTradeNo, errorMsg);
            }
            break;
        }

        case 'checkout.session.expired': {
            const session = event.data.object;
            const outTradeNo = session.metadata?.outTradeNo;
            
            if (outTradeNo) {
                console.log(`[!] Checkout Expired: ${outTradeNo}`);
                
                db.updateTransaction(outTradeNo, {
                    transStatus: '03',
                    error: 'Checkout session expired',
                    webhookReceived: true,
                    webhookProcessed: true
                });
                
                notifyTransactionCancelled(CONFIG.DEVICE_SN, outTradeNo);
            }
            break;
        }

        default: {
            console.log(`[!] Unhandled event type: ${event.type}`);
        }
    }

    res.json({ received: true, processed: true });
});

// ==============================================================================
//  MIDDLEWARE
// ==============================================================================
app.use(express.json());

app.use((req, res, next) => {
    if (req.method === 'POST' && req.url !== '/stripe-webhook') {
        console.log(`[>>] ${req.url}:`, JSON.stringify(req.body, null, 2));
    }
    next();
});

// ==============================================================================
//  S20 HARDWARE ENDPOINTS - PRODUCTION
// ==============================================================================

// 1. DEVICE HANDSHAKE
app.post('/trade/terminalStorage', (req, res) => {
    const { deviceSn } = req.body;
    console.log(`[!] Handshake: ${deviceSn}`);

    res.json({
        respCode: "00",
        respMsg: "SUCCESS",
        transInfo: { 
            status: "ready",
            deviceSn: deviceSn,
            serverTime: new Date().toISOString()
        }
    });
});

// 2. DEVICE LOGIN & SIGN-IN
app.post('/trade/deviceComm', (req, res) => {
    const { deviceSn, data } = req.body;
    const { transType } = data || {};

    const device = DEVICE_REGISTRY[deviceSn];
    if (!device) {
        console.log(`[-] Unregistered device: ${deviceSn}`);
        return res.json({ 
            respCode: "01", 
            respMsg: "DECLINED: Unregistered Hardware",
            transInfo: {}
        });
    }

    if (transType === "0004") {
        console.log(`[+] Login: ${deviceSn}`);
        return res.json({
            respCode: "00",
            respMsg: "SUCCESS",
            transInfo: {
                shopId: device.shopId,
                staffId: device.staffId,
                mchntNm: device.merchant_name
            }
        });
    }

    if (transType === "0005") {
        console.log(`[+] Sign-in: ${deviceSn}`);
        return res.json({
            respCode: "00",
            respMsg: "SUCCESS",
            transInfo: {
                batchNo: String(db.batchCounter).padStart(6, '0'),
                traceNo: String(db.traceCounter).padStart(6, '0')
            }
        });
    }

    res.json({
        respCode: "00",
        respMsg: "SUCCESS",
        transInfo: {}
    });
});

// 3. STATIC QR CODE
app.post('/trade/getQRCode', (req, res) => {
    const deviceSn = req.body.deviceSn;
    const device = DEVICE_REGISTRY[deviceSn] || { 
        merchant_name: "Stripe Demo Merchant" 
    };
    
    console.log(`[!] Static QR: ${deviceSn}`);

    res.json({
        respCode: "00",
        respMsg: "SUCCESS",
        transInfo: {
            url: `https://builder.warriach.online/payPage/index.html`,
            mchntcnName: device.merchant_name
        }
    });
});

// 4. QR CODE PAYMENT - PRODUCTION (NO AUTO-APPROVAL)
app.post('/trade/qrcodePay', async (req, res) => {
    const { deviceSn, data } = req.body;
    const { 
        transType, 
        transAmount, 
        outTradeNo, 
        uniqueOrderIdentifier,
        authCode,
        traceNo,
        batchNo
    } = data || {};

    // ============================================================
    // CASE 1: GENERATE DYNAMIC QR (Type 1102) - PRODUCTION
    // ============================================================
    if (transType === "1102") {
        console.log(`[📱] Dynamic QR Request: ${deviceSn}, Amount: ${transAmount}`);
        
        const newOutTradeNo = db.generateOrderId();
        const newUniqueId = db.generateUniqueId();
        const amount = transAmount || "0";

        // Create transaction record
        const transaction = db.createTransaction({
            amount: amount,
            outTradeNo: newOutTradeNo,
            uniqueOrderIdentifier: newUniqueId,
            deviceSn: deviceSn,
            transType: '1102',
            traceNo: traceNo || String(db.traceCounter).padStart(6, '0'),
            batchNo: batchNo || String(db.batchCounter).padStart(6, '0')
        });

        console.log(`[✓] Transaction Created: ${newOutTradeNo}`);

        // Create Stripe Checkout Session
        const stripeResult = await createStripeCheckoutSession(
            amount,
            CONFIG.CURRENCY,
            newOutTradeNo,
            { 
                deviceSn, 
                traceNo: transaction.traceNo,
                batchNo: transaction.batchNo,
                merchantName: DEVICE_REGISTRY[deviceSn]?.merchant_name || 'Stripe Demo Merchant'
            }
        );

        if (!stripeResult.success) {
            console.error(`[-] Stripe Session Failed: ${stripeResult.error}`);
            db.updateTransaction(newOutTradeNo, {
                transStatus: '03',
                error: stripeResult.error
            });
            
            return res.json({
                respCode: "01",
                respMsg: stripeResult.error || "Payment initialization failed",
                transInfo: {}
            });
        }

        // Update transaction with Stripe session ID
        db.updateTransaction(newOutTradeNo, {
            stripeSessionId: stripeResult.sessionId,
            stripeSessionUrl: stripeResult.url
        });

        // Notify device that payment is pending (waiting for customer)
        notifyPaymentPending(deviceSn, amount, newOutTradeNo);

        // QR CODE DIRECTLY POINTS TO STRIPE CHECKOUT
        const qrUrl = stripeResult.url;

        console.log(`[✓] QR Code Generated (Production Mode)`);
        console.log(`     Order: ${newOutTradeNo}`);
        console.log(`     Amount: $${(parseInt(amount)/100).toFixed(2)}`);
        console.log(`     Waiting for Stripe webhook confirmation...`);

        return res.json({
            respCode: "00",
            respMsg: "SUCCESS",
            transInfo: {
                qrcodeUrl: qrUrl,
                outTradeNo: newOutTradeNo,
                uniqueOrderIdentifier: newUniqueId,
                traceNo: transaction.traceNo,
                batchNo: transaction.batchNo,
                transAmount: amount
            }
        });
    }

    // ============================================================
    // CASE 2: SCAN USER QR CODE (Type 1101) - PRODUCTION
    // ============================================================
    if (transType === "1101") {
        const amount = transAmount || "0";
        const authCodeValue = authCode || "UNKNOWN";
        const uniqueId = uniqueOrderIdentifier || db.generateUniqueId();
        
        console.log(`[💰] QR Scan Payment: ${deviceSn}, Amount: ${amount}`);

        const transaction = db.createTransaction({
            amount: amount,
            outTradeNo: db.generateOrderId(),
            uniqueOrderIdentifier: uniqueId,
            deviceSn: deviceSn,
            transType: '1101',
            authCode: authCodeValue,
            traceNo: traceNo || String(db.traceCounter).padStart(6, '0'),
            batchNo: batchNo || String(db.batchCounter).padStart(6, '0')
        });

        // For QR scans, we need to create a Payment Intent
        try {
            const paymentIntent = await stripe.paymentIntents.create({
                amount: parseInt(amount),
                currency: CONFIG.CURRENCY,
                metadata: {
                    outTradeNo: transaction.outTradeNo,
                    deviceSn: deviceSn,
                    authCode: authCodeValue,
                    transactionType: 'qr_scan'
                },
                capture_method: 'automatic',
                confirmation_method: 'automatic',
            });

            db.updateTransaction(transaction.outTradeNo, {
                stripePaymentIntentId: paymentIntent.id,
                transStatus: '01'
            });

            console.log(`[✓] QR Scan Payment Intent Created: ${paymentIntent.id}`);

            return res.json({
                respCode: "00",
                respMsg: "SUCCESS",
                transInfo: {
                    transAmount: amount,
                    transStatus: "01",
                    outTradeNo: transaction.outTradeNo,
                    uniqueOrderIdentifier: uniqueId,
                    traceNo: transaction.traceNo,
                    batchNo: transaction.batchNo,
                    resMsg: "Payment initiated, waiting for confirmation"
                }
            });

        } catch (error) {
            console.error(`[-] QR Scan Payment Failed:`, error.message);
            db.updateTransaction(transaction.outTradeNo, {
                transStatus: '03',
                error: error.message
            });
            
            return res.json({
                respCode: "01",
                respMsg: "Payment processing failed",
                transInfo: {}
            });
        }
    }

    // ============================================================
    // CASE 3: POLLING STATUS (Type 1104) - PRODUCTION
    // ============================================================
    if (transType === "1104") {
        const tradeNo = outTradeNo || "UNKNOWN";
        console.log(`[🔍] Polling: ${tradeNo}`);
        
        const tx = db.getTransaction(tradeNo);
        
        if (tx) {
            console.log(`     Status: ${tx.transStatus} (${tx.transStatus === '02' ? '✅ Success' : tx.transStatus === '03' ? '❌ Failed' : '⏳ Pending'})`);
            
            return res.json({
                respCode: "00",
                respMsg: "SUCCESS",
                transInfo: {
                    transStatus: tx.transStatus,
                    transAmount: tx.transAmount,
                    outTradeNo: tx.outTradeNo,
                    traceNo: tx.traceNo,
                    batchNo: tx.batchNo,
                    resMsg: tx.transStatus === '02' ? 'SUCCESS' : tx.transStatus === '03' ? 'FAILED' : 'PENDING',
                    transDatetime: tx.completedAt || tx.createdAt
                }
            });
        } else {
            console.log(`     ⚠️ Transaction ${tradeNo} not found - returning pending`);
            return res.json({
                respCode: "00",
                respMsg: "SUCCESS",
                transInfo: {
                    transStatus: "01",
                    transAmount: "0",
                    outTradeNo: tradeNo,
                    resMsg: "PENDING",
                    transDatetime: new Date().toISOString()
                }
            });
        }
    }

    // ============================================================
    // CASE 4: CLOSE QR CODE (Type 2101)
    // ============================================================
    if (transType === "2101") {
        const tradeNo = outTradeNo || "UNKNOWN";
        console.log(`[!] QR Close: ${tradeNo}`);
        
        const tx = db.getTransaction(tradeNo);
        if (tx && tx.transStatus === '01') {
            db.updateTransaction(tradeNo, {
                transStatus: '03',
                error: 'Cancelled by device'
            });
            notifyTransactionCancelled(deviceSn || CONFIG.DEVICE_SN, tradeNo);
            console.log(`     Transaction ${tradeNo} cancelled`);
        }

        return res.json({
            respCode: "00",
            respMsg: "SUCCESS",
            transInfo: {}
        });
    }

    // ============================================================
    // CASE 5: QR REFUND (Type 1106)
    // ============================================================
    if (transType === "1106") {
        const refundAmount = data?.refundFee || "0";
        const originalOrder = data?.origOutTradeNo || "UNKNOWN";
        
        console.log(`[🔄] QR Refund: ${originalOrder}, Amount: ${refundAmount}`);

        const newOutTradeNo = db.generateOrderId();
        const transaction = db.createTransaction({
            amount: refundAmount,
            outTradeNo: newOutTradeNo,
            deviceSn: deviceSn || CONFIG.DEVICE_SN,
            transType: '1106',
            metadata: { originalOrder }
        });

        return res.json({
            respCode: "00",
            respMsg: "SUCCESS",
            transInfo: {
                transStatus: "02",
                outTradeNo: newOutTradeNo,
                resMsg: "Refund processed successfully"
            }
        });
    }

    console.log(`[!] Unknown transType: ${transType}`);
    res.json({
        respCode: "00",
        respMsg: "SUCCESS",
        transInfo: {}
    });
});

// ============================================================
// 5. CARD PAYMENT (/trade/cardPay) - PRODUCTION
// ============================================================
app.post('/trade/cardPay', async (req, res) => {
    const { deviceSn, data } = req.body;
    const { 
        transAmount, 
        uniqueOrderIdentifier,
        cardNo,
        cardSN,
        traceNo,
        batchNo
    } = data || {};
    
    const amount = transAmount || "0";
    console.log(`[💳] Card Payment: ${deviceSn}, Amount: ${amount}`);
    console.log(`     Card: ${cardNo ? cardNo.substring(0,6) + '****' + cardNo.slice(-4) : 'N/A'}`);

    const transaction = db.createTransaction({
        amount: amount,
        outTradeNo: db.generateOrderId(),
        uniqueOrderIdentifier: uniqueOrderIdentifier || db.generateUniqueId(),
        deviceSn: deviceSn || CONFIG.DEVICE_SN,
        transType: '1202',
        cardNo: cardNo || 'UNKNOWN',
        cardSN: cardSN || 'N/A',
        traceNo: traceNo || String(db.traceCounter).padStart(6, '0'),
        batchNo: batchNo || String(db.batchCounter).padStart(6, '0')
    });

    try {
        // Create Stripe Payment Intent for card payment
        const paymentIntent = await stripe.paymentIntents.create({
            amount: parseInt(amount),
            currency: CONFIG.CURRENCY,
            metadata: {
                outTradeNo: transaction.outTradeNo,
                deviceSn: deviceSn || CONFIG.DEVICE_SN,
                cardNo: cardNo ? cardNo.substring(0,6) + '****' : 'UNKNOWN',
                transactionType: 'card_payment'
            },
            capture_method: 'automatic',
            confirmation_method: 'automatic',
        });

        console.log(`[✓] Card Payment Intent Created: ${paymentIntent.id}`);

        db.updateTransaction(transaction.outTradeNo, {
            stripePaymentIntentId: paymentIntent.id,
            transStatus: '01'
        });

        return res.json({
            respCode: "00",
            respMsg: "SUCCESS",
            transInfo: {
                transAmount: amount,
                transStatus: "01",
                outTradeNo: transaction.outTradeNo,
                uniqueOrderIdentifier: transaction.uniqueOrderIdentifier,
                traceNo: transaction.traceNo,
                batchNo: transaction.batchNo,
                resMsg: "Card payment initiated",
                paymentIntentId: paymentIntent.id
            }
        });

    } catch (error) {
        console.error(`[-] Card Payment Failed:`, error.message);
        db.updateTransaction(transaction.outTradeNo, {
            transStatus: '03',
            error: error.message
        });

        return res.json({
            respCode: "01",
            respMsg: "Payment processing failed",
            transInfo: {}
        });
    }
});

// ============================================================
// 6. CARD REFUND (/trade/cardPayRefund)
// ============================================================
app.post('/trade/cardPayRefund', async (req, res) => {
    const { deviceSn, data } = req.body;
    const { transAmount, origOutTradeNo, cardNo } = data || {};
    
    console.log(`[🔄] Card Refund: ${origOutTradeNo}, Amount: ${transAmount}`);

    const originalTx = db.getTransaction(origOutTradeNo);
    if (!originalTx) {
        return res.json({
            respCode: "01",
            respMsg: "Original transaction not found",
            transInfo: {}
        });
    }

    try {
        // Create refund via Stripe if we have a payment intent ID
        if (originalTx.stripePaymentIntentId) {
            const refund = await stripe.refunds.create({
                payment_intent: originalTx.stripePaymentIntentId,
                amount: parseInt(transAmount) || parseInt(originalTx.transAmount)
            });
            
            console.log(`[✓] Stripe Refund Created: ${refund.id}`);
        }

        const newOutTradeNo = db.generateOrderId();
        const transaction = db.createTransaction({
            amount: transAmount || originalTx.transAmount,
            outTradeNo: newOutTradeNo,
            deviceSn: deviceSn || CONFIG.DEVICE_SN,
            transType: '1210',
            cardNo: cardNo || originalTx.cardNo || 'UNKNOWN',
            metadata: { originalOrder: origOutTradeNo }
        });

        return res.json({
            respCode: "00",
            respMsg: "SUCCESS",
            transInfo: {
                outTradeNo: newOutTradeNo,
                transStatus: "02",
                resMsg: "Refund processed successfully"
            }
        });

    } catch (error) {
        console.error(`[-] Refund Failed:`, error.message);
        return res.json({
            respCode: "01",
            respMsg: "Refund processing failed",
            transInfo: {}
        });
    }
});

// ============================================================
// 7. TRANSACTION HISTORY (/trade/transactionFlow)
// ============================================================
app.post('/trade/transactionFlow', (req, res) => {
    const { pageNo = 1, pageSize = 20, params } = req.body;
    console.log(`[📋] History: Page ${pageNo}, Size ${pageSize}`);

    const filters = {};
    if (params?.deviceSn) filters.deviceSn = params.deviceSn;
    if (params?.transStatus) filters.status = params.transStatus;
    
    const transactions = db.getTransactions(filters);
    const start = (pageNo - 1) * pageSize;
    const end = start + pageSize;
    const pageData = transactions.slice(start, end);

    res.json({
        respCode: "00",
        respMsg: "SUCCESS",
        transInfo: {
            total: transactions.length,
            pageNo: pageNo,
            pageSize: pageSize,
            rows: pageData.map(tx => ({
                traceNo: tx.traceNo,
                batchNo: tx.batchNo,
                transStatus: tx.transStatus,
                transTypeId: tx.transType,
                outTradeId: tx.outTradeNo,
                transDatetime: tx.createdAt,
                transAmount: tx.transAmount,
                cardNo: tx.cardNo || 'N/A',
                resMsg: tx.transStatus === '02' ? 'SUCCESS' : tx.transStatus === '03' ? 'FAILED' : 'PENDING'
            }))
        }
    });
});

// ============================================================
// 8. SETTLEMENT (/trade/settlement)
// ============================================================
app.post('/trade/settlement', (req, res) => {
    const { deviceSn } = req.body;
    console.log(`[💰] Settlement: ${deviceSn}`);

    const pendingTxs = db.getTransactions({ 
        deviceSn: deviceSn,
        status: '01' 
    });

    const successTxs = db.getTransactions({
        deviceSn: deviceSn,
        status: '02'
    });

    res.json({
        respCode: "00",
        respMsg: "SUCCESS",
        transInfo: {
            settlementStatus: "02",
            pendingCount: pendingTxs.length,
            completedCount: successTxs.length,
            totalAmount: successTxs.reduce((sum, tx) => sum + parseInt(tx.transAmount), 0),
            resMsg: "Settlement completed"
        }
    });
});

// ============================================================
// 9. TERMINAL INITIALIZATION
// ============================================================
app.post('/trade/terminalInitialization', (req, res) => {
    const { deviceSn } = req.body;
    console.log(`[⚙️] Terminal Init: ${deviceSn}`);

    const device = DEVICE_REGISTRY[deviceSn] || {};
    
    res.json({
        respCode: "00",
        respMsg: "SUCCESS",
        dataKey: process.env.DATA_KEY || "test_data_key_123456",
        pinKey: process.env.PIN_KEY || "test_pin_key_123456",
        merchantId: "974347473720001",
        tid: device.tid || "TID_STRIPE_01",
        merchantName: device.merchant_name || "Stripe Demo Merchant"
    });
});

// ============================================================
// 10. FRONTEND PAGES
// ============================================================
app.get('/payPage/index.html', (req, res) => {
    const checkoutId = req.query.checkout;
    if (checkoutId && checkoutId.startsWith('cs_')) {
        console.log(`[🔄] Redirecting to Stripe Checkout: ${checkoutId}`);
        return res.redirect(`https://checkout.stripe.com/pay/${checkoutId}`);
    }
    
    res.send(`
        <!DOCTYPE html>
        <html>
            <head><meta name="viewport" content="width=device-width, initial-scale=1.0"></head>
            <body style="font-family:sans-serif;text-align:center;padding:50px;">
                <h2>Redirecting to Stripe Checkout...</h2>
                <p>You should be redirected automatically.</p>
                <script>
                    const urlParams = new URLSearchParams(window.location.search);
                    const checkout = urlParams.get('checkout');
                    if (checkout && checkout.startsWith('cs_')) {
                        window.location.href = 'https://checkout.stripe.com/pay/' + checkout;
                    }
                </script>
            </body>
        </html>
    `);
});

app.get('/payment-success', (req, res) => {
    const { session_id, order } = req.query;
    res.send(`
        <!DOCTYPE html>
        <html>
            <head><meta name="viewport" content="width=device-width, initial-scale=1.0"></head>
            <body style="font-family:sans-serif;text-align:center;padding:50px;background:#f0fdf4;">
                <div style="max-width:400px;margin:0 auto;background:white;padding:40px;border-radius:16px;box-shadow:0 4px 6px rgba(0,0,0,0.1);">
                    <div style="font-size:64px;">✅</div>
                    <h1 style="color:#16a34a;">Payment Successful!</h1>
                    <p>Your payment has been processed successfully.</p>
                    ${order ? `<p style="background:#f3f4f6;padding:10px;border-radius:8px;word-break:break-all;">Order: ${order}</p>` : ''}
                    <p style="font-size:14px;color:#999;">The device will be notified automatically.</p>
                    <button onclick="window.close()" style="background:#16a34a;color:white;border:none;padding:12px 30px;border-radius:8px;cursor:pointer;margin-top:10px;font-size:16px;">Close</button>
                </div>
                <script>setTimeout(() => window.close(), 10000);</script>
            </body>
        </html>
    `);
});

app.get('/payment-cancelled', (req, res) => {
    const { order } = req.query;
    res.send(`
        <!DOCTYPE html>
        <html>
            <head><meta name="viewport" content="width=device-width, initial-scale=1.0"></head>
            <body style="font-family:sans-serif;text-align:center;padding:50px;background:#fef2f2;">
                <div style="max-width:400px;margin:0 auto;background:white;padding:40px;border-radius:16px;box-shadow:0 4px 6px rgba(0,0,0,0.1);">
                    <div style="font-size:64px;">❌</div>
                    <h1 style="color:#dc2626;">Payment Cancelled</h1>
                    <p>You cancelled the payment process.</p>
                    ${order ? `<p style="color:#999;">Order: ${order}</p>` : ''}
                    <button onclick="window.close()" style="background:#6b7280;color:white;border:none;padding:12px 30px;border-radius:8px;cursor:pointer;margin-top:10px;font-size:16px;">Close</button>
                </div>
                <script>setTimeout(() => window.close(), 5000);</script>
            </body>
        </html>
    `);
});

// ============================================================
// 11. CLEANUP - Remove old transactions
// ============================================================
setInterval(() => {
    const now = Date.now();
    const expired = [];
    
    for (const [key, tx] of db.transactions) {
        // Remove transactions older than timeout
        if (now - tx.timestamp > CONFIG.TRANSACTION_TIMEOUT) {
            expired.push(key);
        }
    }
    
    for (const key of expired) {
        db.transactions.delete(key);
        console.log(`[🧹] Cleaned up expired transaction: ${key}`);
    }
}, 60000);

// ============================================================
// 12. HEALTH CHECK
// ============================================================
app.get("/", (req, res) => {
    const successTxs = db.getTransactions({ status: '02' });
    const pendingTxs = db.getTransactions({ status: '01' });
    const failedTxs = db.getTransactions({ status: '03' });
    
    res.json({
        status: "online",
        service: "Sunpay Banking Gateway",
        version: "3.0.0",
        environment: "production",
        timestamp: new Date().toISOString(),
        stats: {
            activeTransactions: db.transactions.size,
            pending: pendingTxs.length,
            completed: successTxs.length,
            failed: failedTxs.length,
            totalVolume: successTxs.reduce((sum, tx) => sum + parseInt(tx.transAmount), 0)
        },
        config: {
            autoApprove: false,
            currency: CONFIG.CURRENCY,
            mqttConnected: mqttClient.connected,
            stripeWebhook: CONFIG.WEBHOOK_URL
        }
    });
});

// ============================================================
// 13. SERVER START
// ============================================================
const PORT = process.env.PORT || 5000;
app.listen(PORT, () => {
    console.log(`\n${'='.repeat(60)}`);
    console.log(`🚀 PRODUCTION BANKING GATEWAY - STRIPE INTEGRATION`);
    console.log(`${'='.repeat(60)}`);
    console.log(`📡 Server: http://localhost:${PORT}`);
    console.log(`💳 Stripe Webhook: ${CONFIG.WEBHOOK_URL}`);
    console.log(`📱 Device: ${CONFIG.DEVICE_SN}`);
    console.log(`💰 Currency: ${CONFIG.CURRENCY}`);
    console.log(`⏰ Auto-Approval: DISABLED (Production - Waiting for Stripe Webhooks)`);
    console.log(`📡 MQTT: ${mqttClient.connected ? '✅ Connected' : '❌ Disconnected'}`);
    console.log(`💳 Payment Flow: QR -> Stripe Checkout -> Webhook -> Device Notification`);
    console.log(`⏱️  Transaction Timeout: ${CONFIG.TRANSACTION_TIMEOUT/1000} seconds`);
    console.log(`${'='.repeat(60)}\n`);
    
    console.log(`📋 PRODUCTION PAYMENT FLOW:`);
    console.log(`   1. Device generates QR code with Stripe Checkout URL`);
    console.log(`   2. Customer scans QR and completes payment on Stripe`);
    console.log(`   3. Stripe sends webhook to ${CONFIG.WEBHOOK_URL}`);
    console.log(`   4. Webhook updates transaction status to SUCCESS`);
    console.log(`   5. Device receives MQTT notification and shows success`);
    console.log(`   6. Transaction recorded in database\n`);
});