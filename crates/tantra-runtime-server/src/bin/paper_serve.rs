//! `paper serve` daemon binary: replays a bar tape into the paper exchange and serves the
//! `/api/v2` REST + `/api/v2/stream` surface, exiting cleanly when the tape ends.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Parser, ValueEnum};
use rust_decimal::Decimal;
use tantra_core::Bar;
use tantra_runtime_server::paper_serve::{PaperFeed, PaperServeConfig, run_tape_serve};

#[derive(Clone, Copy, Debug, ValueEnum)]
enum Feed {
    Tape,
    Live,
}

/// Replay a bar tape into the paper exchange and serve the REST surface.
#[derive(Parser, Debug)]
#[command(name = "paper-serve")]
struct Cli {
    /// Tape JSON to replay.
    #[arg(long)]
    tape: PathBuf,
    /// Bind address.
    #[arg(long, default_value = "127.0.0.1:8001")]
    addr: SocketAddr,
    /// Paper account starting cash.
    #[arg(long, default_value = "1000000")]
    cash: Decimal,
    /// Pace replay to the tape's wall-clock deltas.
    #[arg(long)]
    real_time: bool,
    /// IST time (HH:MM) to square off open positions.
    #[arg(long, value_name = "HH:MM")]
    mis_square_off: Option<String>,
    /// Bar feed source (live waits on a channel).
    #[arg(long, value_enum, default_value = "tape")]
    feed: Feed,
}

fn main() -> ExitCode {
    let cli = Cli::parse();

    // The live-feed seam: a real `tantra-market` broker feed (`tantra-market-dhan` /
    // `tantra-market-zerodha`, see `tantra-market` docs/gaps/0003-*.md — real broker
    // WebSocket credentials) would send bars into `tx`. The sender is held here so the
    // channel stays open; the daemon consumes bars until the feed (or the operator) closes it.
    let (feed, _live_feed_tx): (PaperFeed, Option<tokio::sync::mpsc::Sender<Bar>>) = match cli.feed
    {
        Feed::Live => {
            let (tx, rx) = tokio::sync::mpsc::channel::<Bar>(1024);
            (PaperFeed::Live(rx), Some(tx))
        }
        Feed::Tape => (PaperFeed::Tape(Vec::new()), None),
    };

    let config = PaperServeConfig {
        tape: cli.tape,
        addr: cli.addr,
        initial_cash: cli.cash,
        real_time: cli.real_time,
        mis_square_off: cli.mis_square_off,
        feed,
    };

    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("failed to start tokio runtime: {e}");
            return ExitCode::FAILURE;
        }
    };

    match runtime.block_on(run_tape_serve(config, |addr| {
        println!("paper exchange listening on http://{addr}");
    })) {
        Ok(outcome) => {
            println!(
                "paper serve finished: bars_fed={} fills={} orders={}",
                outcome.bars_fed, outcome.fills, outcome.orders
            );
            ExitCode::SUCCESS
        }
        Err(e) => {
            eprintln!("paper serve failed: {e}");
            ExitCode::FAILURE
        }
    }
}
