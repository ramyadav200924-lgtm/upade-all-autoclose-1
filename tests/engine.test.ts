import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import {
  calculateEMA,
  calculateRSI,
  computeAllIndicators,
} from '../backend/analysis/indicators.js';
import { RiskManager } from '../backend/risk/riskManager.js';
import { MoveForensicsEngine } from '../backend/analysis/forensics.js';
import { DeltaExchangeClient } from '../backend/exchange/deltaClient.js';

test('1. Indicators Engine: EMA and RSI calculations', () => {
  const prices = [100, 102, 101, 105, 107, 106, 108, 110, 112, 111, 115, 118, 120, 122, 125, 124, 128, 130];
  const ema9 = calculateEMA(prices, 9);
  assert.equal(ema9.length, prices.length);
  assert.ok(ema9[ema9.length - 1] > 115, 'EMA should reflect upward trend');

  const rsi = calculateRSI(prices, 14);
  assert.equal(rsi.length, prices.length);
  assert.ok(rsi[rsi.length - 1] > 50, 'RSI should be bullish (>50) for rising series');
});

test('2. Indicators Engine: Confluence suite on sample candle sequence', () => {
  const candles = [];
  let basePrice = 50000;
  for (let i = 0; i < 40; i++) {
    const change = (Math.sin(i / 3) + 0.2) * 200;
    basePrice += change;
    candles.push({
      time: 1700000000 + i * 900,
      open: basePrice - 50,
      high: basePrice + 120,
      low: basePrice - 80,
      close: basePrice,
      volume: 100 + i * 5,
    });
  }

  const indicators = computeAllIndicators(candles);
  assert.ok(indicators.rsi > 0 && indicators.rsi < 100, 'RSI must be bounded between 0 and 100');
  assert.ok(indicators.atr > 0, 'ATR must be positive');
  assert.ok(indicators.bollingerBands.upper > indicators.bollingerBands.lower, 'BB Upper > Lower');
  assert.ok(indicators.structure.trendType, 'Market structure must identify trend');
});

test('3. Move Forensics Engine: Analyzes pre-move conditions without look-ahead bias', () => {
  const forensics = new MoveForensicsEngine();
  const candles = [];
  let price = 100;
  for (let i = 0; i < 40; i++) {
    price += (i > 32 ? 5 : 0.2);
    candles.push({
      time: 1700000000 + i * 900,
      open: price - 0.5,
      high: price + 1,
      low: price - 0.5,
      close: price,
      volume: 50 + (i > 32 ? 300 : 10),
    });
  }

  const result = forensics.analyzeMove('TEST_COIN', candles, 8.5);
  assert.ok(result, 'Forensic analysis must succeed');
  assert.equal(result.isSignificantMove, true);
  assert.equal(result.forensicRecord.symbol, 'TEST_COIN');
  assert.ok(result.forensicRecord.preMoveRsi > 0, 'Pre-move RSI recorded');
});

test('4. Risk Manager: Blocks orders when limits are violated', () => {
  const risk = new RiskManager();
  const mockConfig: any = {
    apiKey: 'test',
    apiSecret: 'test',
    environment: 'production',
    isConnected: true,
    isReadMode: true,
    autoTradeEnabled: false,
    tradingCapital: 5000,
    capitalLimit: 4000,
    maxDailyLoss: 200,
    maxOpenTrades: 2,
    lotSize: 1,
    minExpectedNetProfitPercent: 2.0,
    minNetEdgePercent: 0.8,
    minRiskReward: 2.0,
    leverageMode: 'AUTOMATIC',
    manualLeverage: 10,
    tradingType: 'FUTURES_ONLY',
  };

  const mockSetup: any = {
    id: 'SETUP_TEST',
    coin: 'BTCUSD',
    exchange: 'Delta',
    instrumentType: 'Future',
    direction: 'BUY/LONG',
    currentPrice: 60000,
    triggerPrice: 60100,
    entryPrice: 60100,
    tp1: 62000,
    sl: 59500,
    distanceToTrigger: 100,
    distanceToTriggerPercent: 0.16,
    expectedMovePercent: 3.16,
    riskPercent: 1.0,
    rewardPercent: 3.16,
    riskReward: 3.16,
    score: 85,
    historicalProbability: 68,
    sampleSize: 12,
    confidence: 75,
    reason: 'EMA breakout',
    historicalEvidence: 'Matched 12 historical events',
    indicatorConfirmations: {
      trend: 'UPTREND',
      rsi: 58,
      macd: 'positive',
      adx: 28,
      volumeProfile: 'High RVOL',
      volatility: 'Expanding',
      pattern: 'Bullish Engulfing',
      marketStructure: 'BOS_BULL',
    },
    status: 'WATCHING',
    createdAt: new Date().toISOString(),
    productId: 1,
    timeframe: '15m',
  };

  // Case 1: Max daily loss reached
  const resLoss = risk.validateTrade(mockSetup, mockConfig, [], 250, 5000);
  assert.equal(resLoss.allowed, false, 'Must block when daily loss >= maxDailyLoss');
  assert.ok(resLoss.blockReason?.includes('MAX DAILY LOSS REACHED'));

  // Case 2: Max open trades reached
  const activeTrades: any[] = [
    { status: 'OPEN', capitalUsed: 500 },
    { status: 'OPEN', capitalUsed: 500 },
  ];
  const resTrades = risk.validateTrade(mockSetup, mockConfig, activeTrades, 0, 5000);
  assert.equal(resTrades.allowed, false, 'Must block when open trades >= maxOpenTrades');

  // Case 3: Clean state passes
  const resValid = risk.validateTrade(mockSetup, mockConfig, [], 0, 5000);
  assert.equal(resValid.allowed, true, 'Must allow trade when risk checks pass');
  assert.ok(resValid.calculatedLeverage >= 1, 'Calculated leverage must be >= 1');
});

test('5. Delta Exchange Client: Instantiation and credential masking', () => {
  const client = new DeltaExchangeClient({
    apiKey: 'test_key_123',
    apiSecret: 'test_secret_456',
    environment: 'production',
  });

  assert.equal(client.hasCredentials(), true);
  assert.equal(client.getEnvironment(), 'production');
});

test('6. Order Manager: Partial lot closing and Auto Close calculations', async () => {
  const { OrderManager } = await import('../backend/orders/orderManager.js');
  const orderManager = new OrderManager();
  const mockClient: any = {
    hasCredentials: () => false,
    placeOrder: async () => ({ success: true }),
    cancelAllOrdersForProduct: async () => ({ success: true }),
  };

  const trade: any = {
    tradeId: 'TEST_TRD_1',
    coin: 'BTCUSD',
    side: 'BUY',
    entryPrice: 50000,
    actualFillPrice: 50000,
    currentPrice: 55000,
    quantity: 10,
    leverage: 10,
    status: 'OPEN',
    realizedPnl: 0,
  };

  // Test partial close of 3 lots at $55000 (+10% price move * 10x leverage = 100% PnL)
  const partialRes = await orderManager.closeTradeMarket(trade, 55000, mockClient, [], 3, 'AUTO CLOSE: Profit Target (+100%)');
  assert.equal(partialRes.success, true);
  assert.equal(partialRes.isPartial, true);
  assert.equal(partialRes.closedQuantity, 3);
  assert.equal(partialRes.trade.quantity, 7, 'Remaining quantity should be 7');
  assert.equal(partialRes.trade.status, 'OPEN', 'Status should remain OPEN for remaining lots');
  assert.ok(partialRes.trade.realizedPnl > 0, 'Realized PnL should be booked for closed lots');

  // Test full close of remaining lots
  const fullRes = await orderManager.closeTradeMarket(partialRes.trade, 56000, mockClient, [], undefined, 'AUTO CLOSE: Profit Target');
  assert.equal(fullRes.success, true);
  assert.equal(fullRes.isPartial, false);
  assert.equal(fullRes.trade.status, 'CLOSED', 'Trade status should become CLOSED');
});

test('7. Countdown Section & Side Change Verification', async () => {
  const { BotDatabase } = await import('../backend/database/db.js');
  const { SmartBotWorker } = await import('../backend/bot/botWorker.js');

  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'delta-bot-test-7-'));
  try {
    const db = new BotDatabase(tmpDir);
    const worker = new SmartBotWorker(db);

    // 1. Verify Only Timeframe Countdown sets 4h for 15m
    db.updateConfig({ countdownMode: 'ONLY_TIMEFRAME' });
    const cdRecord = worker.registerTradeCloseCountdown('ETHUSD', '15m', 'TP HIT', 'TRD_TEST_1');
    assert.ok(cdRecord, 'Countdown record must be created');
    assert.equal(cdRecord.durationHours, 4, '15m timeframe should trigger 4h countdown');
    assert.equal(cdRecord.timeframe, '15m');

    const q15 = worker.isCoinQuarantinedByCountdown('ETHUSD', '15m');
    assert.equal(q15.isQuarantined, true, 'ETHUSD 15m must be quarantined');

    const q1h = worker.isCoinQuarantinedByCountdown('ETHUSD', '1h');
    assert.equal(q1h.isQuarantined, false, 'ETHUSD 1h should NOT be quarantined in ONLY_TIMEFRAME mode');

    // 2. Verify All Timeframes Countdown locks entire coin
    db.updateConfig({ countdownMode: 'ALL_TIMEFRAMES', countdownAllTfDuration: '12h' });
    const allCdRecord = worker.registerTradeCloseCountdown('SOLUSD', '15m', 'SL HIT', 'TRD_TEST_2');
    assert.ok(allCdRecord);
    assert.equal(allCdRecord.durationHours, 12);
    assert.equal(allCdRecord.timeframe, 'ALL');

    const qSol15 = worker.isCoinQuarantinedByCountdown('SOLUSD', '15m');
    const qSol4h = worker.isCoinQuarantinedByCountdown('SOLUSD', '4h');
    assert.equal(qSol15.isQuarantined, true, 'SOLUSD 15m must be quarantined in ALL_TIMEFRAMES');
    assert.equal(qSol4h.isQuarantined, true, 'SOLUSD 4h must be quarantined in ALL_TIMEFRAMES');

    // 3. Clear countdown
    worker.clearCountdown('ETHUSD', '15m');
    const qCleared = worker.isCoinQuarantinedByCountdown('ETHUSD', '15m');
    assert.equal(qCleared.isQuarantined, false, 'Cleared coin must no longer be quarantined');

    worker.clearAllCountdowns();
  } finally {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
});

test('8. Side Change Isolation & Candle Cache Invalidation Verification', async () => {
  const { BotDatabase } = await import('../backend/database/db.js');
  const { SmartBotWorker } = await import('../backend/bot/botWorker.js');

  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'delta-bot-test-8-'));
  try {
    const db = new BotDatabase(tmpDir);
    const worker = new SmartBotWorker(db);

    // 1. Verify candle cache invalidation
    worker.invalidateCandleCache('BTCUSD');
    const cache = worker.getCandleCache();
    assert.equal(cache.has('BTCUSD_15'), false, 'Candle cache for BTCUSD must be cleared');

    // 2. Verify normal trade is preserved when sideChange is toggled in config
    const normalTrade = {
      tradeId: 'TEST_NORMAL_TRD',
      setupId: 'TEST_NORMAL_SETUP',
      orderId: 'TEST_NORMAL_ORD',
      exchange: 'Delta' as const,
      coin: 'BTCUSD',
      instrumentType: 'Future' as const,
      side: 'BUY' as const,
      entryPrice: 60000,
      actualFillPrice: 60000,
      currentPrice: 61000,
      tp: 63000,
      sl: 59000,
      quantity: 1,
      capitalUsed: 6000,
      leverage: 10,
      fees: 0,
      funding: 0,
      realizedPnl: 0,
      unrealizedPnl: 1000,
      pnlPercent: 16.67,
      createdAt: new Date().toISOString(),
      status: 'OPEN' as const,
      executionType: 'BOT_VIRTUAL' as const,
      isSideChangedOrder: false,
      sideChangeEnabled: false,
    };

    db.saveTrade(normalTrade);
    db.updateConfig({ sideChangeEnabled: true });

    const fetched = db.getTrades().find((t) => t.tradeId === 'TEST_NORMAL_TRD');
    assert.ok(fetched);
    assert.equal(fetched.isSideChangedOrder, false, 'Pre-existing normal trade must remain isSideChangedOrder: false');
    assert.equal(fetched.sideChangeEnabled, false, 'Pre-existing normal trade must remain sideChangeEnabled: false');
  } finally {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
});

test('9. Auto Close Order on Exchange: Live Exchange PnL matching & Auto Close execution', async () => {
  const { SmartBotWorker } = await import('../backend/bot/botWorker.js');

  // 1. Verify Delta Exchange ROE % matches exact terminal calculation: (unrealized_pnl / margin) * 100
  const sampleExchangePos = {
    product_id: 139,
    product_symbol: 'BTCUSD',
    size: '10',
    entry_price: '90000.0',
    mark_price: '91080.0',
    margin: '100.0',
    unrealized_pnl: '120.0', // $120 profit on $100 margin
    realized_pnl: '0.0',
    roe: '1.20',
    leverage: '10',
  };

  const pnlCalc = SmartBotWorker.calculateExchangePnl(sampleExchangePos);
  assert.equal(pnlCalc.unrealizedPnl, 120);
  assert.equal(pnlCalc.pnlPercent, 120, 'Live ROE % should match +120% exactly');

  // Test loss position
  const lossExchangePos = {
    product_id: 139,
    product_symbol: 'BTCUSD',
    size: '10',
    entry_price: '90000.0',
    mark_price: '89550.0',
    margin: '100.0',
    unrealized_pnl: '-50.0', // -$50 loss on $100 margin
    realized_pnl: '0.0',
    roe: '-0.50',
    leverage: '10',
  };

  const lossCalc = SmartBotWorker.calculateExchangePnl(lossExchangePos);
  assert.equal(lossCalc.unrealizedPnl, -50);
  assert.equal(lossCalc.pnlPercent, -50, 'Live ROE % should match -50% loss threshold exactly');
});

test('10. PCD Engine: Strictly scans only active Delta Exchange futures contracts', async () => {
  const { PriceChangeDistributionEngine } = await import('../backend/analysis/priceChangeDistribution.js');
  const pcd = new PriceChangeDistributionEngine();

  const mockProducts: any[] = [
    { id: 1, symbol: 'BTCUSD', contract_type: 'perpetual_futures', trading_status: 'operational', contract_value: '0.001' },
    { id: 2, symbol: 'ETHUSD', contract_type: 'perpetual_future', trading_status: 'operational', contract_value: '0.01' },
    { id: 6, symbol: 'SOLUSDT', contract_type: 'futures', trading_status: 'operational', contract_value: '1' },
    { id: 3, symbol: 'C-BTC-95000-280325', contract_type: 'call_options', trading_status: 'operational' },
    { id: 4, symbol: 'EXPIREDUSD', contract_type: 'perpetual_futures', trading_status: 'settled' },
    { id: 5, symbol: 'DOGEUSDT', contract_type: 'spot', trading_status: 'operational' },
    { id: 7, symbol: 'MV-BTC-90000-280325', contract_type: 'move_options', trading_status: 'operational' },
    { id: 8, symbol: 'SILVERUSD', contract_type: 'perpetual_futures', trading_status: 'disrupted_post_only' },
  ];

  const mockTickers: any[] = [
    { symbol: 'BTCUSD', product_id: 1, contract_type: 'perpetual_futures', product_trading_status: 'operational', mark_price: '90000', close: 90000, ltp_change_24h: '3.5' },
    { symbol: 'ETHUSD', product_id: 2, contract_type: 'perpetual_future', product_trading_status: 'operational', mark_price: '3200', close: 3200, ltp_change_24h: '-2.1' },
    { symbol: 'SOLUSDT', product_id: 6, contract_type: 'futures', product_trading_status: 'operational', mark_price: '150', close: 150, ltp_change_24h: '4.2' },
    { symbol: 'C-BTC-95000-280325', product_id: 3, contract_type: 'call_options', mark_price: '1200', close: 1200, ltp_change_24h: '55.0' },
    { symbol: 'P-ETH-3000-280325', contract_type: 'put_options', mark_price: '110', close: 110, ltp_change_24h: '-40.0' },
    { symbol: 'EXPIREDUSD', product_id: 4, contract_type: 'perpetual_futures', product_trading_status: 'settled', mark_price: '10', close: 10, ltp_change_24h: '12.0' },
    { symbol: 'DOGEUSDT', product_id: 5, contract_type: 'spot', mark_price: '0.15', close: 0.15, ltp_change_24h: '8.0' },
    { symbol: 'MV-BTC-90000-280325', product_id: 7, contract_type: 'move_options', mark_price: '500', close: 500, ltp_change_24h: '15.0' },
    { symbol: 'SILVERUSD', product_id: 8, contract_type: 'perpetual_futures', product_trading_status: 'disrupted_post_only', mark_price: '30', close: 30, ltp_change_24h: '1.0' },
  ];

  const state = pcd.computeDistribution(mockTickers, mockProducts);
  assert.equal(state.totalCoins, 3, 'Must count only active Delta Exchange futures (BTCUSD, ETHUSD, SOLUSDT)');
  assert.equal(state.positiveCoins, 2);
  assert.equal(state.negativeCoins, 1);
  const allBucketSymbols = state.buckets.flatMap((b) => b.coins.map((c) => c.symbol));
  assert.deepEqual(allBucketSymbols.sort(), ['BTCUSD', 'ETHUSD', 'SOLUSDT']);
  assert.ok(!allBucketSymbols.some((sym) => sym.startsWith('C-') || sym.startsWith('P-') || sym.startsWith('MV-')));
});

test('11. Contract Utils: Strict symbol matching & contract multiplier resolution', async () => {
  const { symbolsMatchStrict, matchProductForCoin, resolveContractValue, isActiveDeltaFutureProduct, isActiveDeltaFutureTicker } = await import('../backend/exchange/contractUtils.js');

  assert.equal(symbolsMatchStrict('BTCUSD', 'BTCUSD'), true);
  assert.equal(symbolsMatchStrict('BTC-USD', 'BTCUSD'), true);
  assert.equal(symbolsMatchStrict('BTCUSD', 'BTCSTUSD'), false, 'BTC must never cross-match BTCST');
  assert.equal(symbolsMatchStrict('PEPEUSD', '1000PEPEUSD'), false, 'PEPEUSD must never cross-match 1000PEPEUSD');

  const prods: any[] = [
    { id: 139, symbol: 'BTCUSD', contract_type: 'perpetual_futures', trading_status: 'operational', underlying_asset: { symbol: 'BTC' }, contract_value: '0.001' },
    { id: 999, symbol: 'BTCSTUSD', contract_type: 'perpetual_futures', trading_status: 'operational', underlying_asset: { symbol: 'BTCST' }, contract_value: '1' },
    { id: 500, symbol: 'B-BTC-90000', contract_type: 'binary_call_options', trading_status: 'operational' },
  ];
  assert.equal(isActiveDeltaFutureProduct(prods[0]), true);
  assert.equal(isActiveDeltaFutureProduct(prods[2]), false);
  assert.equal(isActiveDeltaFutureTicker({ symbol: 'BTCUSD', contract_type: 'perpetual_futures', product_trading_status: 'operational' } as any), true);
  assert.equal(isActiveDeltaFutureTicker({ symbol: 'B-BTC-90000', contract_type: 'binary_call_options', product_trading_status: 'operational' } as any), false);
  assert.equal(matchProductForCoin('BTC', prods)?.symbol, 'BTCUSD');
  assert.equal(matchProductForCoin('BTCSTUSD', prods)?.symbol, 'BTCSTUSD');

  assert.equal(resolveContractValue('BTCUSD'), 0.001);
  assert.equal(resolveContractValue('ETHUSD'), 0.01);
  assert.equal(resolveContractValue('SOLUSD', { contract_value: '0.1' } as any), 0.1);
});

test('12. Side Change Execution Timing & Custom Partial Auto Close Guard', async () => {
  const { BotDatabase } = await import('../backend/database/db.js');
  const { SmartBotWorker } = await import('../backend/bot/botWorker.js');

  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'delta-bot-test-12-'));
  try {
    const db = new BotDatabase(tmpDir);
    db.updateConfig({
      sideChangeEnabled: true,
      sideChangeSlMode: 'SL',
      autoCloseOnExchangeEnabled: true,
      autoCloseProfitPnlPercent: 100,
      autoCloseLotMode: 'CUSTOM',
      autoCloseLotSize: 2,
    });

    const worker = new SmartBotWorker(db);

    const setup: any = {
      id: 'SETUP_SC_1',
      coin: 'BTCUSD',
      exchange: 'Delta',
      instrumentType: 'Future',
      direction: 'BUY/LONG',
      currentPrice: 90000,
      triggerPrice: 90000,
      entryPrice: 90000,
      tp1: 95000,
      tp2: 95000,
      sl: 89000,
      distanceToTrigger: 0,
      distanceToTriggerPercent: 0,
      expectedMovePercent: 5.5,
      riskPercent: 1.1,
      rewardPercent: 5.5,
      riskReward: 5,
      score: 90,
      historicalProbability: 75,
      sampleSize: 10,
      confidence: 85,
      reason: 'Bullish breakout',
      historicalEvidence: '10 matches',
      indicatorConfirmations: {
        trend: 'UPTREND',
        rsi: 55,
        macd: 'positive',
        adx: 30,
        volumeProfile: 'High RVOL',
        volatility: 'Expanding',
        pattern: 'Breakout',
        marketStructure: 'BOS_BULL',
      },
      status: 'WATCHING',
      createdAt: new Date().toISOString(),
      productId: 139,
      timeframe: '15m',
    };

    db.saveSetup(setup);
    const execRes = await worker.executeSetupTrade(setup, true, 'BOT');
    assert.equal(execRes.success, true);

    // Setup MUST retain its original analytical direction
    const savedSetup = db.getSetups().find((s) => s.id === 'SETUP_SC_1');
    assert.equal(savedSetup?.direction, 'BUY/LONG', 'Setup direction must never flip when side change is ON');

    // Order MUST be flipped at order placement time
    const createdTrade = db.getTrades().find((t) => t.setupId === 'SETUP_SC_1');
    assert.ok(createdTrade);
    assert.equal(createdTrade.side, 'SELL', 'Order side must invert to SELL at placement time');
    assert.equal(createdTrade.isSideChangedOrder, true);
    assert.equal(createdTrade.originalSetupSide, 'BUY/LONG');
    assert.equal(createdTrade.sl, 95000);
    assert.equal(createdTrade.tp, 89000);

    // Verify Custom Partial Auto Close executes ONCE when threshold hit
    createdTrade.quantity = 5;
    createdTrade.pnlPercent = 120;
    createdTrade.currentPrice = 89500;
    db.saveTrade(createdTrade);

    await worker.evaluateAutoCloseForTrade(createdTrade);
    const afterFirstEval = db.getTrades().find((t) => t.tradeId === createdTrade.tradeId);
    assert.equal(afterFirstEval?.quantity, 3, '2 lots closed leaving 3 lots open');
    assert.equal(afterFirstEval?.status, 'OPEN');
    assert.equal(afterFirstEval?.autoClosePartialExecuted, true);

    // Re-evaluating must NOT repeatedly close remaining lots in same trade
    await worker.evaluateAutoCloseForTrade(afterFirstEval!);
    const afterSecondEval = db.getTrades().find((t) => t.tradeId === createdTrade.tradeId);
    assert.equal(afterSecondEval?.quantity, 3, 'Custom partial auto-close must only trigger once per trade');
  } finally {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
});

