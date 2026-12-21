//! `owner_of_shared_account` inverts `shared_account_id_for`.

use tantra_core::AccountId;
use tantra_runtime_engine::exec::paper_exchange::{owner_of_shared_account, shared_account_id_for};
use tantra_runtime_engine::portfolio::profile_store::DEFAULT_USER_ID;

#[test]
fn every_owner_round_trips() {
    for owner in [DEFAULT_USER_ID, "alice", "a:b", "rest-api", ":", "अर्जुन"] {
        assert_eq!(
            owner_of_shared_account(&shared_account_id_for(owner)),
            Some(owner)
        );
    }
}

#[test]
fn other_accounts_have_no_owner() {
    for id in ["", "zerodha-1", "rest-apix", "rest"] {
        assert_eq!(owner_of_shared_account(&AccountId::from(id)), None, "{id}");
    }
}
