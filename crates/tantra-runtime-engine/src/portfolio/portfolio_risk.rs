//! Pure book builders shared by `GET /portfolios/{id}/risk`, `POST /portfolios/{id}/impact` and
//! `GET /reports/concentration`: the signed held book from a valued summary, and its gross
//! (long-only) view for the ledger concentration math. No I/O, no clock.

use std::collections::{BTreeMap, BTreeSet};

use rust_decimal::Decimal;
use tantra_core::{Currency, InstrumentId, Money};
use tantra_ledger::allocation::concentration::BookValuation;
use tantra_runtime_api::PortfolioSummaryResponse;

/// The signed, live-marked book of a valued portfolio (base-currency accounts only).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeldBook {
    /// Net signed market value per instrument, summed across accounts, positions and holdings.
    pub signed: BTreeMap<InstrumentId, Decimal>,
    /// Instruments whose net signed market value is negative.
    pub shorts: BTreeSet<InstrumentId>,
    /// Free cash (may be negative).
    pub cash: Decimal,
    /// `cash + positions_value` of the summary.
    pub equity: Decimal,
    /// The summary's base currency.
    pub currency: Currency,
}

/// Builds the [`HeldBook`] of a valued summary, skipping excluded (non-base-currency) accounts.
pub fn held_book(summary: &PortfolioSummaryResponse) -> HeldBook {
    let excluded: BTreeSet<&str> = summary
        .excluded_accounts
        .iter()
        .map(String::as_str)
        .collect();
    let mut signed: BTreeMap<InstrumentId, Decimal> = BTreeMap::new();
    let rows = summary
        .positions
        .iter()
        .map(|p| (&p.account_id, &p.instrument, p.market_value))
        .chain(
            summary
                .holdings
                .iter()
                .map(|h| (&h.account_id, &h.instrument, h.market_value)),
        );
    for (account, instrument, value) in rows {
        if excluded.contains(account.as_str()) {
            continue;
        }
        *signed.entry(instrument.clone()).or_insert(Decimal::ZERO) += value;
    }
    let shorts = signed
        .iter()
        .filter(|(_, v)| **v < Decimal::ZERO)
        .map(|(k, _)| k.clone())
        .collect();
    HeldBook {
        signed,
        shorts,
        cash: summary.cash,
        equity: summary.equity,
        currency: summary.base_currency,
    }
}

/// The gross view the ledger concentration math accepts: `|market value|` per instrument and
/// cash clamped at zero. Workaround for the ledger's long-only `BookValuation`; see
/// `tantra-ledger/docs/gaps/0025-concentration-signed-books.md`.
pub fn gross_book(book: &HeldBook) -> BookValuation {
    BookValuation {
        positions: book
            .signed
            .iter()
            .map(|(k, v)| (k.clone(), Money::new(v.abs(), book.currency)))
            .collect(),
        cash: Money::new(book.cash.max(Decimal::ZERO), book.currency),
    }
}
