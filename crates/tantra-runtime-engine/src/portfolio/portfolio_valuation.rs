//! Pure valuation of a stored [`PortfolioDocument`] against supplied marks (gap 0040).
//!
//! No I/O and no clock: the caller supplies the marks, so the result is deterministic.

use std::collections::{BTreeMap, BTreeSet};

use rust_decimal::Decimal;
use tantra_core::{InstrumentId, PositionSide};
use tantra_ledger::portfolio::Product;
use tantra_runtime_api::PortfolioSummaryResponse;
use tantra_runtime_api::wire::{PortfolioAccount, PortfolioHolding, PortfolioPosition};

use tantra_runtime_persistence::portfolios::PortfolioDocument;

/// Values `doc` at `marks`.
///
/// An instrument with no mark is valued at its average price (zero unrealized PnL) and listed in
/// `unmarked_instruments`. Totals cover only accounts in the document's base currency; the rest
/// are listed in `excluded_accounts`. `Delivery` positions are reported as holdings, every other
/// product as positions. Quantities are signed (negative when short).
///
/// Equity is `cash + Σ signed market value`, so a short's (negative) market value offsets the
/// sale proceeds the stored `cash` is assumed to already include (broker-style cash reporting).
pub fn value_document(
    doc: &PortfolioDocument,
    marks: &BTreeMap<InstrumentId, Decimal>,
) -> PortfolioSummaryResponse {
    let mut accounts_out = Vec::new();
    let mut positions_out = Vec::new();
    let mut holdings_out = Vec::new();
    let mut unmarked = BTreeSet::new();
    let mut excluded = Vec::new();
    let (mut cash, mut positions_value) = (Decimal::ZERO, Decimal::ZERO);
    let (mut unrealized, mut realized) = (Decimal::ZERO, Decimal::ZERO);

    let mut accounts: Vec<_> = doc.accounts.iter().collect();
    accounts.sort_by(|a, b| a.id.cmp(&b.id));
    for account in accounts {
        let mut account_value = Decimal::ZERO;
        let mut account_unrealized = Decimal::ZERO;
        let mut account_realized = Decimal::ZERO;
        for held in &account.positions {
            let p = &held.position;
            let qty = p.quantity.value();
            if qty.is_zero() {
                continue;
            }
            let signed = match p.side {
                PositionSide::Long => qty,
                PositionSide::Short => -qty,
            };
            let avg = p.avg_price.value();
            let mark = match marks.get(&p.instrument) {
                Some(m) => *m,
                None => {
                    unmarked.insert(p.instrument.clone());
                    avg
                }
            };
            let market_value = signed * mark;
            let pnl = (mark - avg) * signed;
            account_value += market_value;
            account_unrealized += pnl;
            account_realized += p.realized_pnl.amount();
            if held.product == Product::Delivery {
                holdings_out.push(PortfolioHolding {
                    account_id: account.id.clone(),
                    instrument: p.instrument.clone(),
                    quantity: signed,
                    avg_price: avg,
                    market_value,
                });
            } else {
                positions_out.push(PortfolioPosition {
                    account_id: account.id.clone(),
                    instrument: p.instrument.clone(),
                    quantity: signed,
                    avg_price: avg,
                    market_value,
                    unrealized_pnl: pnl,
                });
            }
        }
        let account_cash = account.cash.amount();
        accounts_out.push(PortfolioAccount {
            account_id: account.id.clone(),
            currency: account.currency,
            cash: account_cash,
            positions_value: account_value,
            equity: account_cash + account_value,
        });
        if account.currency == doc.base_currency {
            cash += account_cash;
            positions_value += account_value;
            unrealized += account_unrealized;
            realized += account_realized;
        } else {
            excluded.push(account.id.clone());
        }
    }

    PortfolioSummaryResponse {
        revision: doc.revision,
        base_currency: doc.base_currency,
        accounts: accounts_out,
        positions: positions_out,
        holdings: holdings_out,
        cash,
        positions_value,
        equity: cash + positions_value,
        unrealized_pnl: unrealized,
        realized_pnl: realized,
        unmarked_instruments: unmarked.into_iter().collect(),
        excluded_accounts: excluded,
    }
}
