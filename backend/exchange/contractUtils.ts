import type { DeltaProduct, DeltaTicker } from '../../src/types/index.js';

const INACTIVE_STATUSES = new Set([
  'settled',
  'expired',
  'inactive',
  'closed',
  'delisted',
  'halted',
  'disrupted_post_only',
]);

const FUTURE_CONTRACT_TYPES = new Set([
  'perpetual_futures',
  'perpetual_future',
  'futures',
  'future',
  'dated_futures',
  'dated_future',
  'linear_futures',
  'inverse_futures',
]);

export function isFutureContractType(contractType?: string | null): boolean {
  const ct = (contractType || '').toLowerCase().trim();
  if (!ct) return false;
  if (ct.includes('option') || ct === 'spot' || ct === 'index' || ct.startsWith('binary')) {
    return false;
  }
  return FUTURE_CONTRACT_TYPES.has(ct) || ct.endsWith('_future') || ct.endsWith('_futures');
}

export function normalizeSymbol(sym?: string | null): string {
  return (sym || '').replace(/[-_/]/g, '').toUpperCase().trim();
}

/**
 * Strictly checks whether a Delta Exchange product is an active Future contract
 * (perpetual_futures / perpetual_future / dated_futures / futures), excluding options (C-/P-/MV-), spot, and settled/expired contracts.
 */
export function isActiveDeltaFutureProduct(p?: DeltaProduct | null): boolean {
  if (!p || !p.symbol) return false;
  if (p.symbol.startsWith('C-') || p.symbol.startsWith('P-') || p.symbol.startsWith('MV-')) return false;

  if (!isFutureContractType(p.contract_type)) return false;

  if (p.trading_status && INACTIVE_STATUSES.has(p.trading_status.toLowerCase())) {
    return false;
  }

  return true;
}

/**
 * Matches a Delta Exchange product strictly without loose substring collisions
 * (e.g., prevents PEPEUSD from matching 1000PEPEUSD or BTC from matching BTCST).
 */
export function matchProductForCoin(
  coin: string,
  products: DeltaProduct[],
  productId?: number
): DeltaProduct | undefined {
  if (!products || products.length === 0) return undefined;

  if (productId !== undefined && productId !== null) {
    const byId = products.find((p) => p.id === productId);
    if (byId) return byId;
  }

  if (!coin) return undefined;
  const targetNorm = normalizeSymbol(coin);

  // Prefer active future contracts on exact symbol match
  const exactActive = products.find(
    (p) => isActiveDeltaFutureProduct(p) && (p.symbol === coin || normalizeSymbol(p.symbol) === targetNorm)
  );
  if (exactActive) return exactActive;

  const exactAny = products.find(
    (p) => p.symbol === coin || normalizeSymbol(p.symbol) === targetNorm
  );
  if (exactAny) return exactAny;

  // Underlying match ONLY for USD/USDT perpetual/futures pairs
  const activeByUnderlying = products.find((p) => {
    if (!isActiveDeltaFutureProduct(p)) return false;
    const underlying = normalizeSymbol(p.underlying_asset?.symbol);
    if (!underlying) return false;
    const symNorm = normalizeSymbol(p.symbol);
    return (
      targetNorm === underlying &&
      (symNorm === `${underlying}USD` || symNorm === `${underlying}USDT`)
    );
  });

  return activeByUnderlying;
}

/**
 * Matches a ticker to active Delta Exchange Futures contracts.
 * When `products` is populated, requires a strict match against an active future contract.
 */
export function isActiveDeltaFutureTicker(
  ticker?: DeltaTicker | null,
  products?: DeltaProduct[]
): boolean {
  if (!ticker || !ticker.symbol) return false;
  if (ticker.symbol.startsWith('C-') || ticker.symbol.startsWith('P-') || ticker.symbol.startsWith('MV-')) return false;

  const ct = (ticker.contract_type || '').toLowerCase();
  if (ct && !isFutureContractType(ct)) return false;

  const tradingStatus = String((ticker as any).product_trading_status || ticker.status || '').toLowerCase();
  if (tradingStatus && INACTIVE_STATUSES.has(tradingStatus)) return false;

  if (products && products.length > 0) {
    const activeFutures = products.filter(isActiveDeltaFutureProduct);
    const tickerNorm = normalizeSymbol(ticker.symbol);
    const matched = activeFutures.find(
      (p) =>
        (ticker.product_id && p.id === ticker.product_id) ||
        p.symbol === ticker.symbol ||
        normalizeSymbol(p.symbol) === tickerNorm
    );
    return Boolean(matched);
  }

  // Fallback when products list is not yet fetched
  if (ct) {
    return isFutureContractType(ct);
  }

  return true;
}

/**
 * Strict symbol equality helper (normalized separators, no substring collisions).
 */
export function symbolsMatchStrict(a?: string | null, b?: string | null): boolean {
  if (!a || !b) return false;
  if (a === b) return true;
  return normalizeSymbol(a) === normalizeSymbol(b);
}

/**
 * Resolves Delta Exchange contract multiplier (contract_value) for accurate PnL & Margin.
 */
export function resolveContractValue(
  symbol?: string,
  product?: DeltaProduct | null,
  storedContractValue?: number
): number {
  if (storedContractValue !== undefined && storedContractValue > 0 && !isNaN(storedContractValue)) {
    return storedContractValue;
  }

  if (product?.contract_value) {
    const parsed = parseFloat(String(product.contract_value));
    if (!isNaN(parsed) && parsed > 0) {
      return parsed;
    }
  }

  const upper = (symbol || '').toUpperCase();
  if (upper.startsWith('BTC')) return 0.001;
  if (upper.startsWith('ETH')) return 0.01;
  if (upper.startsWith('SOL')) return 0.1;
  return 1;
}
