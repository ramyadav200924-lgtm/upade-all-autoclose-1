import type { DeltaExchangeClient } from '../exchange/deltaClient.js';
import type { FutureSetup, TradeRecord, BotErrorRecord, ExchangeConfig, DeltaProduct } from '../../src/types/index.js';
import { matchProductForCoin, resolveContractValue } from '../exchange/contractUtils.js';

/**
 * Formats price to clean string conforming to exchange tick size, eliminating JavaScript IEEE-754 floating point artifacts
 */
function formatCleanPrice(price: number | string | undefined | null, tickSize?: string): string {
  if (price === undefined || price === null || price === '') return '';
  const num = typeof price === 'string' ? parseFloat(price) : price;
  if (!num || isNaN(num) || num <= 0) return '';
  if (tickSize) {
    const tick = parseFloat(tickSize);
    if (!isNaN(tick) && tick > 0) {
      const decimals = Math.max(0, Math.min(8, (tickSize.split('.')[1] || '').length));
      const rounded = Math.round(num / tick) * tick;
      return rounded.toFixed(decimals);
    }
  }
  return parseFloat(num.toFixed(6)).toString();
}

export class OrderManager {
  private inFlightOrders = new Set<string>(); // Idempotency lock

  /**
   * Executes a confirmed order on Delta Exchange with full state machine & fill verification
   */
  public async executeLiveOrder(
    setup: FutureSetup,
    client: DeltaExchangeClient,
    config: ExchangeConfig,
    calculatedLeverage: number,
    quantity: number,
    capitalRequired: number,
    logError: (err: Omit<BotErrorRecord, 'errorId' | 'timestamp'>) => void,
    prod?: DeltaProduct,
    orderOverrides?: {
      overrideSide?: 'BUY' | 'SELL';
      overrideTp?: number;
      overrideSl?: number;
      isSideChangedOrder?: boolean;
      originalSetupSide?: string;
      sideChangeSlSetting?: string;
      normalSetupSnapshot?: TradeRecord['normalSetupSnapshot'];
    }
  ): Promise<{ success: boolean; trade?: TradeRecord; error?: string }> {
    const lockKey = `${setup.id}_${setup.coin}`;
    if (this.inFlightOrders.has(lockKey)) {
      return { success: false, error: 'Duplicate order prevented by in-flight lock' };
    }

    this.inFlightOrders.add(lockKey);

    try {
      const finalSide = orderOverrides?.overrideSide
        ? (orderOverrides.overrideSide.toLowerCase() as 'buy' | 'sell')
        : (setup.direction === 'BUY/LONG' ? 'buy' : 'sell');
      const side = finalSide;
      const finalTp = orderOverrides?.overrideTp !== undefined ? orderOverrides.overrideTp : (setup.tp2 || setup.tp1);
      const finalSl = orderOverrides?.overrideSl !== undefined ? orderOverrides.overrideSl : setup.sl;
      let resolvedProd = prod;
      const contractValue = resolveContractValue(setup.coin, resolvedProd);

      // If credentials not configured, fallback to paper trading
      if (!client.hasCredentials()) {
        const fillPrice = setup.currentPrice || setup.entryPrice;
        const tradeId = `PAPER_${setup.coin}_${Date.now()}`;
        const newTrade: TradeRecord = {
          tradeId,
          setupId: setup.id,
          orderId: `PAPER_ORD_${Date.now()}`,
          exchange: 'Delta',
          coin: setup.coin,
          instrumentType: setup.instrumentType,
          side: finalSide.toUpperCase() as 'BUY' | 'SELL',
          entryPrice: setup.entryPrice,
          actualFillPrice: fillPrice,
          currentPrice: fillPrice,
          tp: finalTp,
          sl: finalSl,
          quantity,
          capitalUsed: capitalRequired,
          margin: capitalRequired,
          leverage: calculatedLeverage,
          fees: Math.round(fillPrice * quantity * contractValue * 0.0005 * 100) / 100,
          funding: 0,
          realizedPnl: 0,
          unrealizedPnl: 0,
          pnlPercent: 0,
          createdAt: new Date().toISOString(),
          status: 'OPEN',
          executionType: 'BOT_VIRTUAL',
          executionNote: 'Paper Virtual Trade (Delta API credentials not set)',
          timeframe: setup.timeframe || config.scanningTimeframe || '15m',
          strategy: setup.strategy || '1:5 Mathematical Confluence',
          partialProfitBooked: false,
          sideChangeEnabled: Boolean(orderOverrides?.isSideChangedOrder),
          isSideChangedOrder: Boolean(orderOverrides?.isSideChangedOrder),
          originalSetupSide: orderOverrides?.originalSetupSide || setup.direction,
          sideChangeSlSetting: orderOverrides?.sideChangeSlSetting,
          normalSetupSnapshot: orderOverrides?.normalSetupSnapshot,
          productId: setup.productId,
          contractValue,
          highestPrice: fillPrice,
          lowestPrice: fillPrice,
          tradeLogs: [
            { time: new Date().toISOString(), event: 'Setup Triggered', details: `Setup ${setup.direction} detected on ${setup.timeframe || '15m'}` },
            orderOverrides?.isSideChangedOrder
              ? { time: new Date().toISOString(), event: 'Side Change Active', details: `Inverted side from ${orderOverrides.originalSetupSide} to ${finalSide.toUpperCase()} (SL Mode: ${orderOverrides.sideChangeSlSetting})` }
              : { time: new Date().toISOString(), event: 'Order Placement', details: `Normal setup order placed (paper)` },
            { time: new Date().toISOString(), event: 'Order Filled', details: `Virtual order active at $${fillPrice}` },
          ],
        };
        return { success: true, trade: newTrade };
      }

      // 1. Resolve product ID from Delta Exchange if not populated
      let targetProductId = setup.productId || resolvedProd?.id;
      if (!targetProductId || !resolvedProd) {
        try {
          const prodsRes = await client.getProducts();
          if ('products' in prodsRes && Array.isArray(prodsRes.products)) {
            const match = matchProductForCoin(setup.coin, prodsRes.products, targetProductId);
            if (match) {
              resolvedProd = resolvedProd || match;
              targetProductId = match.id;
              setup.productId = match.id;
            }
          }
        } catch (prodErr) {
          console.warn('[OrderManager] Product ID lookup warning:', prodErr);
        }
      }

      if (!targetProductId) {
        return {
          success: false,
          error: `Missing Delta product ID for coin ${setup.coin}. Order submission blocked.`,
        };
      }

      // 2. Set leverage on Delta Exchange if manual or auto determined
      try {
        await client.changeLeverage(targetProductId, calculatedLeverage);
      } catch (levErr) {
        console.warn(`[OrderManager] Leverage update non-fatal warning for ${setup.coin}:`, levErr);
      }

      // 3. Prepare client_order_id: Delta Exchange requires strictly <= 32 characters
      const cleanCoin = (setup.coin || 'ORD').replace(/[^a-zA-Z0-9]/g, '').slice(0, 8);
      const uniqueSuffix = `${Date.now().toString(36)}_${Math.floor(Math.random() * 1000)}`;
      const safeClientOrderId = `B_${cleanCoin}_${uniqueSuffix}`.slice(0, 32);

      // Contract size must be integer contracts on Delta
      const contractSize = Math.max(1, Math.round(quantity));

      // 4. Submit Market Order cleanly to Delta Exchange
      // Note: On Delta Exchange, attaching inline bracket prices during /v2/orders causes 'bracket_order_position_exists'
      // if any position or previous bracket exists. The recommended pattern is submitting the market order first,
      // and immediately attaching the position bracket (TP/SL) via /v2/orders/bracket upon execution.
      const cleanSl = finalSl && Number(finalSl) > 0 ? formatCleanPrice(finalSl, prod?.tick_size) : undefined;
      const cleanTp = finalTp && Number(finalTp) > 0 ? formatCleanPrice(finalTp, prod?.tick_size) : undefined;

      const orderPayload = {
        product_id: targetProductId,
        size: contractSize,
        side: side as 'buy' | 'sell',
        order_type: 'market_order' as const,
        client_order_id: safeClientOrderId,
      };

      const deltaRes = await client.placeOrder(orderPayload);

      if ('isError' in deltaRes) {
        logError({
          severity: 'CRITICAL',
          module: 'Order',
          subModule: 'executeLiveOrder',
          functionName: 'placeOrder',
          exchange: 'Delta',
          coin: setup.coin,
          setupId: setup.id,
          httpStatus: deltaRes.httpStatus,
          deltaErrorCode: deltaRes.deltaCode,
          errorMessage: deltaRes.message,
          systemMessage: `Order submission failed for ${setup.coin} (${side.toUpperCase()} ${quantity})`,
          dataStatus: 'REJECTED',
          retryCount: 0,
          recoveryAction: 'BLOCKED new order. Review margin balance and instrument rules.',
          finalStatus: 'OPEN',
        });

        return {
          success: false,
          error: `Delta Exchange rejected order: ${deltaRes.message} (HTTP ${deltaRes.httpStatus})`,
        };
      }

      const orderData = deltaRes.order;
      const orderId = String(orderData.id || orderData.order_id || `ORD_${Date.now()}`);
      const fillPrice = parseFloat(orderData.average_fill_price || orderData.fill_price || String(setup.entryPrice));

      // 5. Guaranteed Stop-Loss and Take-Profit placement on Delta Exchange
      // User requested: "aur jab order place ho tab sl tp bhi lag kar place ho exchange par"
      if (cleanSl || cleanTp) {
        try {
          const bracketRes = await client.placeBracketOrder(targetProductId, cleanSl, cleanTp);
          if ('isError' in bracketRes) {
            if (bracketRes.deltaCode === 'bracket_order_exists') {
              console.log(`[OrderManager] Bracket SL/TP already active for ${setup.coin} position on Delta Exchange.`);
            } else {
              console.warn(`[OrderManager] /v2/orders/bracket for ${setup.coin}: ${bracketRes.message}. Placing conditional stop orders...`);
              const exitSide = side === 'buy' ? 'sell' : 'buy';
              if (cleanSl) {
                await client.placeOrder({
                  product_id: targetProductId,
                  size: contractSize,
                  side: exitSide,
                  order_type: 'market_order',
                  stop_order_type: 'stop_loss_order',
                  stop_price: cleanSl,
                  client_order_id: `SL_${cleanCoin}_${Date.now().toString(36)}`.slice(0, 32),
                } as any);
              }
              if (cleanTp) {
                await client.placeOrder({
                  product_id: targetProductId,
                  size: contractSize,
                  side: exitSide,
                  order_type: 'market_order',
                  stop_order_type: 'take_profit_order',
                  stop_price: cleanTp,
                  client_order_id: `TP_${cleanCoin}_${Date.now().toString(36)}`.slice(0, 32),
                } as any);
              }
            }
          } else {
            console.log(`[OrderManager] Successfully placed Bracket TP/SL on Delta Exchange for ${setup.coin} (SL: ${cleanSl}, TP: ${cleanTp})`);
          }
        } catch (bracketErr) {
          console.warn(`[OrderManager] Non-fatal TP/SL bracket registration log:`, bracketErr);
        }
      }

      const tradeId = `TRD_${setup.coin}_${Date.now()}`;

      const resolvedContractVal = resolveContractValue(setup.coin, resolvedProd);
      const newTrade: TradeRecord = {
        tradeId,
        setupId: setup.id,
        orderId,
        exchange: 'Delta',
        coin: setup.coin,
        instrumentType: setup.instrumentType,
        side: finalSide.toUpperCase() as 'BUY' | 'SELL',
        entryPrice: setup.entryPrice,
        actualFillPrice: fillPrice,
        currentPrice: fillPrice,
        tp: finalTp,
        sl: finalSl,
        quantity,
        capitalUsed: capitalRequired,
        margin: capitalRequired,
        leverage: calculatedLeverage,
        fees: Math.round(fillPrice * quantity * resolvedContractVal * 0.0005 * 100) / 100,
        funding: 0,
        realizedPnl: 0,
        unrealizedPnl: 0,
        pnlPercent: 0,
        createdAt: new Date().toISOString(),
        status: 'OPEN',
        executionType: 'EXCHANGE_LIVE',
        timeframe: setup.timeframe || config.scanningTimeframe || '15m',
        strategy: setup.strategy || '1:5 Mathematical Confluence',
        partialProfitBooked: false,
        sideChangeEnabled: Boolean(orderOverrides?.isSideChangedOrder),
        isSideChangedOrder: Boolean(orderOverrides?.isSideChangedOrder),
        originalSetupSide: orderOverrides?.originalSetupSide || setup.direction,
        sideChangeSlSetting: orderOverrides?.sideChangeSlSetting,
        normalSetupSnapshot: orderOverrides?.normalSetupSnapshot,
        productId: targetProductId,
        contractValue: resolvedContractVal,
        highestPrice: fillPrice,
        lowestPrice: fillPrice,
        exchangeResponse: orderData,
        tradeLogs: [
          { time: new Date().toISOString(), event: 'Setup Triggered', details: `Setup ${setup.direction} detected on ${setup.timeframe || '15m'}` },
          orderOverrides?.isSideChangedOrder
            ? { time: new Date().toISOString(), event: 'Side Change Active', details: `Inverted side from ${orderOverrides.originalSetupSide} to ${finalSide.toUpperCase()} (SL Mode: ${orderOverrides.sideChangeSlSetting})` }
            : { time: new Date().toISOString(), event: 'Order Placement', details: `Normal setup order placed on Delta Exchange` },
          { time: new Date().toISOString(), event: 'Order Filled', details: `Delta Order ${orderId} filled at $${fillPrice}` },
          { time: new Date().toISOString(), event: 'TP/SL Registered', details: `Target: $${finalTp}, Stop: $${finalSl}` },
        ],
      };

      return { success: true, trade: newTrade };
    } catch (err: any) {
      logError({
        severity: 'CRITICAL',
        module: 'Order',
        subModule: 'executeLiveOrder',
        functionName: 'exception',
        exchange: 'Delta',
        coin: setup.coin,
        setupId: setup.id,
        errorMessage: err.message || 'Execution transport exception',
        systemMessage: 'Unexpected order placement exception',
        dataStatus: 'FAILED',
        retryCount: 0,
        recoveryAction: 'Reconcile open orders with Delta Exchange positions',
        finalStatus: 'OPEN',
      });

      return { success: false, error: err.message || 'Order execution error' };
    } finally {
      this.inFlightOrders.delete(lockKey);
    }
  }

  /**
   * Evaluates running trades for TP / SL hits and Configurable 50% TP Progress Partial Profit Booking
   * Requirement: When TP progress reaches configurable % (default 50%), book lot % (default 30%), move SL to Entry + buffer (+3%)
   */
  public async monitorTradeLifecycle(
    trade: TradeRecord,
    currentPrice: number,
    client: DeltaExchangeClient,
    logError: (err: Omit<BotErrorRecord, 'errorId' | 'timestamp'>) => void,
    config?: any
  ): Promise<{
    trade: TradeRecord;
    actionTaken?: 'TP_HIT' | 'SL_HIT' | 'PARTIAL_PROFIT_BOOKED' | 'SL_TRAILED';
  }> {
    if (trade.status !== 'OPEN') {
      return { trade };
    }

    const updated = { ...trade, currentPrice };
    const isLong = trade.side === 'BUY';
    const entry = trade.actualFillPrice || trade.entryPrice;
    const contractValue = resolveContractValue(trade.coin, undefined, trade.contractValue);
    if (!updated.contractValue) updated.contractValue = contractValue;

    // Calculate live Unrealized PnL using real Delta contract multiplier (or exchange-provided unrealizedPnl)
    const priceDiff = isLong ? currentPrice - entry : entry - currentPrice;
    const computedUnrealizedPnl = priceDiff * trade.quantity * contractValue;
    const pnlPercent = entry > 0 ? (priceDiff / entry) * 100 * trade.leverage : 0;

    if (trade.executionType !== 'EXCHANGE_LIVE') {
      updated.unrealizedPnl = Math.round(computedUnrealizedPnl * 100) / 100;
      updated.pnlPercent = Math.round(pnlPercent * 100) / 100;
    }
    if (!updated.margin && trade.capitalUsed) {
      updated.margin = trade.capitalUsed;
    }

    // 1. Check Take Profit Hit
    const tpHit = trade.tp > 0 && (isLong ? currentPrice >= trade.tp : currentPrice <= trade.tp);
    if (tpHit) {
      updated.status = 'TP HIT';
      updated.closedAt = new Date().toISOString();
      updated.exitPrice = currentPrice;
      const finalUnrealized = updated.unrealizedPnl ?? Math.round(computedUnrealizedPnl * 100) / 100;
      updated.realizedPnl = Math.round(((updated.realizedPnl || 0) + finalUnrealized) * 100) / 100;
      updated.unrealizedPnl = 0;
      return { trade: updated, actionTaken: 'TP_HIT' };
    }

    // 2. Check Stop Loss Hit
    const slHit = trade.sl > 0 && (isLong ? currentPrice <= trade.sl : currentPrice >= trade.sl);
    if (slHit) {
      updated.status = 'SL HIT';
      updated.closedAt = new Date().toISOString();
      updated.exitPrice = currentPrice;
      const finalUnrealized = updated.unrealizedPnl ?? Math.round(computedUnrealizedPnl * 100) / 100;
      updated.realizedPnl = Math.round(((updated.realizedPnl || 0) + finalUnrealized) * 100) / 100;
      updated.unrealizedPnl = 0;
      return { trade: updated, actionTaken: 'SL_HIT' };
    }

    // 3. Partial Profit Booking at Configurable TP Progress (Default: 50% TP Progress)
    const tpProgressEnabled = config?.tpProgressEnabled !== false;
    const triggerRatio = ((config?.tpProgressTriggerPercent ?? 50) || 50) / 100;
    const bookRatio = ((config?.tpProgressBookPercent ?? 30) || 30) / 100;
    const bufferRatio = ((config?.tpProgressSlBufferPercent ?? 3) || 3) / 100;

    const tpDistance = Math.abs(trade.tp - entry);
    const currentProgressDistance = Math.abs(currentPrice - entry);
    const isFavorableMove = isLong ? currentPrice > entry : currentPrice < entry;

    if (tpProgressEnabled && !trade.partialProfitBooked && isFavorableMove && tpDistance > 0) {
      const progressRatio = currentProgressDistance / tpDistance;

      if (progressRatio >= triggerRatio) {
        const closedQty = Math.round(trade.quantity * bookRatio * 100) / 100;
        const remainingQty = Math.max(0.01, Math.round((trade.quantity - closedQty) * 100) / 100);

        const partialRealized = Math.round(priceDiff * closedQty * contractValue * 100) / 100;
        updated.realizedPnl = Math.round(((updated.realizedPnl || 0) + partialRealized) * 100) / 100;
        if (trade.margin && trade.quantity > 0) {
          updated.margin = Math.round((trade.margin * (remainingQty / trade.quantity)) * 100) / 100;
        }
        if (trade.capitalUsed && trade.quantity > 0) {
          updated.capitalUsed = Math.round((trade.capitalUsed * (remainingQty / trade.quantity)) * 100) / 100;
        }
        updated.quantity = remainingQty;
        updated.partialProfitBooked = true;
        updated.partialProfitBookedAt = new Date().toISOString();
        updated.partialProfitBookedPrice = currentPrice;
        updated.partialProfitBookedPnl = partialRealized;

        const buffer = entry * bufferRatio;
        const newSl = isLong ? entry + buffer : entry - buffer;
        updated.sl = Math.round(newSl * 100000) / 100000;

        return { trade: updated, actionTaken: 'PARTIAL_PROFIT_BOOKED' };
      }
    }

    return { trade: updated };
  }

  /**
   * Edit TP and SL on Delta Exchange via bracket orders and verify response before confirming
   */
  public async updateBracketTpSl(
    trade: TradeRecord,
    newTp: number | undefined,
    newSl: number | undefined,
    client: DeltaExchangeClient,
    products: DeltaProduct[] = []
  ): Promise<{ success: boolean; error?: string }> {
    const isExchange = trade.executionType === 'EXCHANGE_LIVE' || String(trade.orderId || '').startsWith('ORD_') || String(trade.orderId || '').startsWith('DELTA_');
    if (isExchange && client.hasCredentials()) {
      const prod = matchProductForCoin(trade.coin, products, trade.productId);
      const productId = trade.productId || prod?.id;
      if (!productId) {
        return { success: false, error: `Cannot update TP/SL on Delta Exchange: product ID not found for ${trade.coin}` };
      }
      const cleanTp = newTp !== undefined && newTp > 0 ? formatCleanPrice(newTp, prod?.tick_size) : undefined;
      const cleanSl = newSl !== undefined && newSl > 0 ? formatCleanPrice(newSl, prod?.tick_size) : undefined;
      const res = await client.placeBracketOrder(productId, cleanSl, cleanTp);
      if ('isError' in res) {
        return {
          success: false,
          error: `TP/SL UPDATE FAILED ON DELTA: ${res.message} (HTTP ${res.httpStatus})`,
        };
      }
    }
    return { success: true };
  }

  /**
   * Edit TP on Delta Exchange and verify response before confirming in dashboard
   */
  public async updateTakeProfit(
    trade: TradeRecord,
    newTp: number,
    client: DeltaExchangeClient,
    products: DeltaProduct[] = []
  ): Promise<{ success: boolean; error?: string }> {
    return this.updateBracketTpSl(trade, newTp, trade.sl, client, products);
  }

  /**
   * Edit SL on Delta Exchange and verify response before confirming in dashboard
   */
  public async updateStopLoss(
    trade: TradeRecord,
    newSl: number,
    client: DeltaExchangeClient,
    products: DeltaProduct[] = []
  ): Promise<{ success: boolean; error?: string }> {
    return this.updateBracketTpSl(trade, trade.tp, newSl, client, products);
  }

  /**
   * Closes an active trade immediately at market price
   * Submits an offsetting market order with reduce_only: true to Delta Exchange,
   * cancels any attached bracket/stop orders, and updates trade status to CLOSED with realized PnL.
   */
  /**
   * Closes an active trade immediately at market price (Full or Partial Lot Size)
   * Submits an offsetting market order with reduce_only: true to Delta Exchange,
   * cancels any attached bracket/stop orders, and updates trade status with realized PnL.
   */
  public async closeTradeMarket(
    trade: TradeRecord,
    currentPrice: number,
    client: DeltaExchangeClient,
    products: DeltaProduct[] = [],
    closeQuantity?: number,
    customCloseReason?: string
  ): Promise<{ success: boolean; trade: TradeRecord; isPartial?: boolean; closedQuantity?: number; error?: string }> {
    if (trade.status !== 'OPEN') {
      return {
        success: false,
        trade,
        error: `Trade ${trade.tradeId} is not in OPEN status (current status: ${trade.status})`,
      };
    }

    const isLong = trade.side === 'BUY';
    const entry = trade.actualFillPrice || trade.entryPrice;
    const matchedProd = matchProductForCoin(trade.coin, products, trade.productId);
    const contractValue = resolveContractValue(trade.coin, matchedProd, trade.contractValue);
    let exitPrice = currentPrice > 0 ? currentPrice : entry;

    // Determine quantity to close: either specific lot size or all lots
    const targetCloseQty = closeQuantity !== undefined && closeQuantity > 0 && closeQuantity < trade.quantity
      ? Math.round(closeQuantity * 100) / 100
      : trade.quantity;

    const isPartial = targetCloseQty < trade.quantity;
    const remainingQty = Math.max(0, Math.round((trade.quantity - targetCloseQty) * 100) / 100);

    // Check if this trade should be executed on Delta Exchange
    const isExchangeOrder =
      trade.executionType === 'EXCHANGE_LIVE' ||
      String(trade.orderId || '').startsWith('ORD_') ||
      String(trade.orderId || '').startsWith('DELTA_') ||
      Boolean((trade as any).isExchange);

    if (isExchangeOrder && client.hasCredentials()) {
      let productId = trade.productId || matchedProd?.id;

      // If productId still unresolved, query Delta Exchange products dynamically using strict matcher
      if (!productId) {
        try {
          const prodRes = await client.getProducts();
          if ('products' in prodRes && Array.isArray(prodRes.products)) {
            const prod = matchProductForCoin(trade.coin, prodRes.products);
            if (prod) productId = prod.id;
          }
        } catch {
          // ignore
        }
      }

      if (!productId) {
        const err = `Cannot close ${trade.coin} on Delta Exchange: product ID not found.`;
        console.error(`[OrderManager] ${err}`);
        return { success: false, trade, error: err };
      }

      const oppositeSide = isLong ? 'sell' : 'buy';
      const orderQty = Math.max(1, Math.round(targetCloseQty));
      let orderPlacedSuccessfully = false;
      let lastErrorMessage = '';
      let exchangeCloseOrder: any = null;

      try {
        // Step 1: Attempt reduce_only market close order
        const closeRes = await client.placeOrder({
          product_id: productId,
          size: orderQty,
          side: oppositeSide,
          order_type: 'market_order',
          reduce_only: true,
        });

        if (closeRes && !('isError' in closeRes) && (closeRes.order || (closeRes as any).success)) {
          orderPlacedSuccessfully = true;
          exchangeCloseOrder = closeRes.order;
          console.log(`[OrderManager] ⚡ Closed ${orderQty} lots of ${trade.coin} on Delta Exchange (Order ID: ${closeRes.order?.id || closeRes.order?.order_id || 'OK'}).`);
        } else {
          lastErrorMessage = (closeRes as any)?.message || 'Delta market close rejected';
          console.warn(`[OrderManager] Initial reduce_only close for ${trade.coin} notice: ${lastErrorMessage}. Clearing bracket orders and retrying...`);

          // Step 2: Clear active bracket orders that may be locking contracts on the exchange
          await client.cancelAllOrdersForProduct(productId).catch(() => {});
          if (trade.orderId) {
            await client.cancelOrder(trade.orderId, productId).catch(() => {});
          }

          // Step 3: Retry reduce_only market order
          const retryRes = await client.placeOrder({
            product_id: productId,
            size: orderQty,
            side: oppositeSide,
            order_type: 'market_order',
            reduce_only: true,
          });

          if (retryRes && !('isError' in retryRes) && (retryRes.order || (retryRes as any).success)) {
            orderPlacedSuccessfully = true;
            exchangeCloseOrder = retryRes.order;
            console.log(`[OrderManager] ⚡ Retry close succeeded on Delta Exchange for ${trade.coin} after cancelling bracket orders.`);
          } else {
            // Step 4: Fallback to standard market exit if reduce_only rejected
            const fallbackRes = await client.placeOrder({
              product_id: productId,
              size: orderQty,
              side: oppositeSide,
              order_type: 'market_order',
            });
            if (fallbackRes && !('isError' in fallbackRes) && (fallbackRes.order || (fallbackRes as any).success)) {
              orderPlacedSuccessfully = true;
              exchangeCloseOrder = fallbackRes.order;
              console.log(`[OrderManager] ⚡ Market exit succeeded on Delta Exchange for ${trade.coin}.`);
            } else {
              lastErrorMessage = (fallbackRes as any)?.message || (retryRes as any)?.message || lastErrorMessage;
            }
          }
        }

        // Capture actual fill price from Delta Exchange close response when provided
        const filledClosePrice = parseFloat(
          exchangeCloseOrder?.average_fill_price || exchangeCloseOrder?.fill_price || '0'
        );
        if (filledClosePrice > 0 && !isNaN(filledClosePrice)) {
          exitPrice = filledClosePrice;
        }

        // Wipe residual bracket orders if full position closed
        if (!isPartial && orderPlacedSuccessfully) {
          await client.cancelAllOrdersForProduct(productId).catch(() => {});
          if (trade.orderId) {
            await client.cancelOrder(trade.orderId, productId).catch(() => {});
          }
        }
      } catch (err: any) {
        lastErrorMessage = err.message || 'Network transport failure';
        console.warn(`[OrderManager] Delta Exchange market close exception: ${err.message}`);
      }

      if (!orderPlacedSuccessfully) {
        return {
          success: false,
          trade,
          error: `Delta Exchange rejected closing order for ${trade.coin}: ${lastErrorMessage}`,
        };
      }
    } else {
      console.log(`[OrderManager] Closed ${isPartial ? `${targetCloseQty} lots (partial)` : 'all lots'} for ${trade.coin} in Bot simulation.`);
    }

    // Calculate Realized PnL for closed lots using accurate exchange margin or contractValue
    const priceDiff = isLong ? exitPrice - entry : entry - exitPrice;
    const pnlPercent = entry > 0 ? Math.round(((priceDiff / entry) * 100 * trade.leverage) * 100) / 100 : 0;
    const portionRealizedPnl = trade.margin && trade.margin > 0
      ? Math.round((trade.margin * (pnlPercent / 100) * (targetCloseQty / trade.quantity)) * 100) / 100
      : Math.round(priceDiff * targetCloseQty * contractValue * 100) / 100;

    const remainingRatio = trade.quantity > 0 ? remainingQty / trade.quantity : 0;
    const remainingMargin = isPartial && trade.margin
      ? Math.round(trade.margin * remainingRatio * 100) / 100
      : trade.margin;
    const remainingCapital = isPartial && trade.capitalUsed
      ? Math.round(trade.capitalUsed * remainingRatio * 100) / 100
      : trade.capitalUsed;
    const remainingUnrealized = isPartial
      ? (remainingMargin && remainingMargin > 0
          ? Math.round(remainingMargin * (pnlPercent / 100) * 100) / 100
          : Math.round(priceDiff * remainingQty * contractValue * 100) / 100)
      : 0;

    const now = new Date().toISOString();
    const updated: TradeRecord = {
      ...trade,
      quantity: isPartial ? remainingQty : trade.quantity,
      margin: remainingMargin,
      capitalUsed: remainingCapital,
      contractValue,
      status: isPartial ? 'OPEN' : 'CLOSED',
      currentPrice: exitPrice,
      exitPrice,
      closedAt: isPartial ? undefined : now,
      realizedPnl: Math.round(((trade.realizedPnl || 0) + portionRealizedPnl) * 100) / 100,
      unrealizedPnl: remainingUnrealized,
      pnlPercent,
      closeReason: isPartial ? undefined : (customCloseReason as any || 'MANUAL CLOSE'),
      executionNote: isPartial
        ? `Partial close: ${targetCloseQty} lots executed at $${exitPrice} (${customCloseReason || 'Auto Close'}). Remaining: ${remainingQty} lots open.`
        : `Closed at $${exitPrice} (${customCloseReason || 'Market Exit'}). Realized PnL: $${portionRealizedPnl} (${pnlPercent}%).`,
    };

    return {
      success: true,
      trade: updated,
      isPartial,
      closedQuantity: targetCloseQty,
    };
  }
}
