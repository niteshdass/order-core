// Explicit order state machine. Every transition not listed here is rejected.
export type OrderState =
  | 'PENDING_PAYMENT'
  | 'PAID'
  | 'FULFILLED'
  | 'PARTIALLY_REFUNDED'
  | 'REFUNDED'
  | 'EXPIRED'
  | 'CANCELLED';

export const TRANSITIONS: Record<OrderState, OrderState[]> = {
  PENDING_PAYMENT: ['PAID', 'EXPIRED', 'CANCELLED'],
  // A late payment success may still revive an expired order if stock can be re-reserved.
  EXPIRED: ['PAID', 'CANCELLED'],
  PAID: ['FULFILLED', 'PARTIALLY_REFUNDED', 'REFUNDED'],
  FULFILLED: ['PARTIALLY_REFUNDED', 'REFUNDED'],
  PARTIALLY_REFUNDED: ['PARTIALLY_REFUNDED', 'REFUNDED'],
  REFUNDED: [],
  CANCELLED: [],
};

export function canTransition(from: OrderState, to: OrderState): boolean {
  return TRANSITIONS[from]?.includes(to) ?? false;
}

// Payment-attempt states form a monotone order: an attempt never moves backwards.
const PAYMENT_RANK: Record<string, number> = { pending: 0, processing: 1, failed: 2, succeeded: 2 };
export function paymentCanMove(from: string, to: string): boolean {
  if (from === 'succeeded' || from === 'failed') return false; // terminal per attempt
  return PAYMENT_RANK[to] > PAYMENT_RANK[from];
}
