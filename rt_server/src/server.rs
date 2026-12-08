// Starts the controller.
use dotenv::dotenv;
use futures::future::join_all;
use local_ip_address::local_ip;
use std::sync::Arc;
use tracing::{error, info, Level};
use tracing_subscriber::{reload, EnvFilter};

use crate::engine_letf::start2;
use crate::markets::letf_market::LETFMarketType;
use crate::postprocs::{nav, var};
use crate::processor_bulk::PricingStyle;
use crate::processor_curr::RTOperatingMode;
use crate::processor_setup_actor::start_setup_actor;
use crate::trade::TradeRep;
use crate::trades::trade_letf::TradeTypes;
use crate::{all_markets, engine_actor, portfolio_results, processor_setup};
use tracing::{Event, Subscriber};
use tracing_subscriber::{
    fmt::{
        format::{FormatEvent, FormatFields, Writer},
        time::{FormatTime, SystemTime},
        FmtContext, FormattedFields,
    },
    registry::LookupSpan,
};

// Show the innermost span and retain the owning processor's identity.
struct InnermostSpanFormat;

impl<S, N> FormatEvent<S, N> for InnermostSpanFormat
where
    S: Subscriber + for<'lookup> LookupSpan<'lookup>,
    N: for<'writer> FormatFields<'writer> + 'static,
{
    fn format_event(
        &self,
        ctx: &FmtContext<'_, S, N>,
        mut writer: Writer<'_>,
        event: &Event<'_>,
    ) -> std::fmt::Result {
        let ansi = writer.has_ansi_escapes();
        let dim = if ansi { "\x1b[2m" } else { "" };
        let bold = if ansi { "\x1b[1m" } else { "" };
        let reset = if ansi { "\x1b[0m" } else { "" };

        write!(writer, "{dim}")?;
        SystemTime.format_time(&mut writer)?;
        write!(writer, "{reset}")?;

        let metadata = event.metadata();
        let level_color = if ansi {
            match *metadata.level() {
                Level::ERROR => "\x1b[31m",
                Level::WARN => "\x1b[33m",
                Level::INFO => "\x1b[32m",
                Level::DEBUG => "\x1b[34m",
                Level::TRACE => "\x1b[35m",
            }
        } else {
            ""
        };
        write!(
            writer,
            " {level_color}{:>5}{reset} {dim}{}{reset}: ",
            metadata.level(),
            metadata.target()
        )?;

        if let Some(span) = ctx.parent_span() {
            if span.name() != "processor" {
                if let Some(processor) = span.scope().find(|span| span.name() == "processor") {
                    let extensions = processor.extensions();
                    if let Some(fields) = extensions.get::<FormattedFields<N>>() {
                        if !fields.is_empty() {
                            write!(writer, "{fields}: ")?;
                        }
                    }
                }
            }
            write!(writer, "{bold}{}{reset}", span.name())?;

            let extensions = span.extensions();
            if let Some(fields) = extensions.get::<FormattedFields<N>>() {
                if !fields.is_empty() {
                    write!(writer, "{{{fields}}}")?;
                }
            }

            write!(writer, ": ")?;
        }

        ctx.format_fields(writer.by_ref(), event)?;
        writeln!(writer)
    }
}

/// Start the configured pricing pipelines, diagnostics, and post-processors.
pub async fn run_all() {
    info!("Reading data from .env");
    dotenv().ok(); // .env is loaded.
    let host = std::env::var("HOST").expect("Could not find HOST in .env");
    let kafka_port = std::env::var("KAFKA_PORT").expect("Could not find KAFKA_PORT in .env");
    let kafka_server = format!("{host}:{kafka_port}");
    let pos_topic =
        std::env::var("POSITIONS_TOPIC").expect("Could not find POSITIONS_TOPIC in .env"); // "air_options.ao.option_positions"
    let mkt_topic = std::env::var("MKT_RAW_TOPIC").expect("Could not find MKT_RAW_TOPIC in .env"); // "air_options.ao.mkt_events"
    let results_topic =
        std::env::var("RESULTS_TOPIC").expect("Could not find RESULTS_TOPIC in .env"); //"air_options.ao.results"
    let setup_topic = std::env::var("SETUP_TOPIC").expect("Could not find SETUP_TOPIC in .env");
    let _market_port = std::env::var("MARKET_PORT").expect("Could not find MARKET_PORT in .env");
    let _pricing_port = std::env::var("PRICING_PORT").expect("Could not find PRICING_PORT in .env");
    let debug_level = std::env::var("DEBUG_LEVEL").expect("Could not find DEBUG in .env");
    let pricing_mode = match std::env::var("PRICING_MODE")
        .expect("Could not find PRICING_MODE in .env")
        .as_str()
    {
        "sequential" => PricingStyle::Sequential,
        "parallel_one_thread" => PricingStyle::ParallelSingleThread,
        _ => PricingStyle::Parallel,
    };
    info!("Using pricing style: {:?}", pricing_mode);
    let operating_mode = match std::env::var("OPERATING_MODE")
        .expect("Could not find OPERATING_MODE in .env")
        .as_str()
    {
        "single" => RTOperatingMode::SingleBuffer,
        _ => RTOperatingMode::DoubleBuffer,
    };
    info!("Operating in {:?} mode", operating_mode);
    // number of middle processors.
    let nb_middle_procs = match operating_mode {
        RTOperatingMode::SingleBuffer => 0,
        _ => 1,
    };

    let kafka_params = engine_actor::KafkaParams {
        kafka_server: kafka_server.clone(),
        pos_topic: pos_topic.clone(),
        mkt_topic: mkt_topic.clone(),
        results_topic: results_topic.clone(),
    };

    let kafka_params2 = engine_actor::KafkaParams {
        kafka_server: kafka_server.clone(),
        pos_topic,
        mkt_topic: mkt_topic.clone(),
        results_topic: "letf.risk2".to_string(),
    };

    let tracing_level = match debug_level.as_str() {
        "info" => Level::INFO,
        "debug" => Level::DEBUG,
        _ => Level::INFO,
    };

    // Reloadable log filter layer
    let initial_filter = EnvFilter::from_default_env().add_directive(tracing_level.into());
    let (_reload_layer, reload_handle) = reload::Layer::new(initial_filter.clone());

    tracing_subscriber::fmt()
        .with_env_filter(initial_filter)
        .event_format(InnermostSpanFormat)
        //.compact() // Focuses on the current span/target
        //.with_target(true)
        .init();

    // this below is enabled if you want to reload and all.
    //    tracing_subscriber::registry()
    //        .with(tracing_subscriber::fmt::layer())
    //        .with(reload_layer)
    //        .init();

    let mut all_handles = vec![];
    let markets_used = vec!["curr".to_string(), "new".to_string()];

    let (initial_trades, all_markets) = init_letf();
    let portfolio_results = Arc::new(portfolio_results::PortfolioResults::default());

    let Ok(local_ip_address) = local_ip() else {
        error!("Error getting local IP addres.");
        return;
    };

    info!("Starting main system controller.");
    info!("Starting {} middle processors.", nb_middle_procs);
    let (all_actors, mut all_actors_handles, state_distr_new) = start2(
        kafka_params,
        all_markets.clone(),
        markets_used.clone(),
        initial_trades.clone(),
        (),
        nb_middle_procs,
        operating_mode.clone(),
        pricing_mode.clone(),
        portfolio_results.clone(),
    )
    .await;

    info!("Starting main system controller.");
    let (all_actors2, mut all_actors_handles2, _state_distr_new2) = start2(
        kafka_params2,
        all_markets.clone(),
        markets_used,
        initial_trades.clone(),
        (),
        0, // 0 middle processors (TODO: CHECK THIS)
        RTOperatingMode::SingleBuffer,
        pricing_mode,
        portfolio_results.clone(),
    )
    .await;

    let diagnostics_future = processor_setup::diagnostics(
        local_ip_address.to_string(),
        all_markets,
        initial_trades,
        reload_handle,
        state_distr_new.clone(),
        portfolio_results,
    );
    let diagnostic_join = tokio::spawn(async move {
        match diagnostics_future.await {
            Ok(_) => {
                info!("Starting diagnostics.");
            }
            Err(e) => {
                error!("Diagnostics failed: {:?} - continuing without it.", e);
            }
        }
    });
    all_handles.push(diagnostic_join);

    // postprocessing handles
    let mut total_nav_processor = nav::NavProcessor::new(&kafka_server, &results_topic, "")
        .expect("Could not start NAV processor");
    let total_nav = tokio::spawn(async move {
        total_nav_processor.run_ignore().await;
    });

    let mut total_var_processor = var::VarProcessor::new_with_market_config(
        &kafka_server,
        &results_topic,
        "",
        0.95,
        &mkt_topic,
        250,
        20,
    )
    .expect("Could not start VaR processor");

    let total_var = tokio::spawn(async move {
        total_var_processor.run_ignore().await;
    });

    // this creates the setup actor.
    let setup_actor_handle = start_setup_actor(host.clone(), setup_topic.clone(), all_actors).await;
    let setup_actor_handle2 =
        start_setup_actor(host.clone(), setup_topic.clone(), all_actors2).await;

    info!("All relevant actors initialized.");
    all_handles.append(&mut all_actors_handles);
    all_handles.push(setup_actor_handle);
    // post processing handles
    all_handles.push(total_nav);
    all_handles.push(total_var);
    // kafka_params2 setup.
    all_handles.append(&mut all_actors_handles2);
    all_handles.push(setup_actor_handle2);

    join_all(all_handles).await;
}

// initialize the letf market.
fn init_letf() -> (
    Arc<TradeRep<TradeTypes>>,
    Arc<all_markets::AllMarkets<Arc<LETFMarketType>>>,
) {
    let initial_trades = Arc::new(TradeRep::<TradeTypes>::default()); // defines the type of trades.
    let all_markets = Arc::new(all_markets::AllMarkets::<Arc<LETFMarketType>>::new()); // how many in-between markets there are.

    (initial_trades, all_markets)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{self, Write};
    use std::sync::Mutex;
    use tracing::Instrument;

    #[derive(Clone, Default)]
    struct LogBuffer(Arc<Mutex<Vec<u8>>>);

    impl Write for LogBuffer {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn tracing_retains_processor_through_nested_spans_and_spawned_tasks() {
        let buffer = LogBuffer::default();
        let writer = buffer.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .event_format(InnermostSpanFormat)
            .with_writer(move || writer.clone())
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async {
                for name in ["risk_current", "risk_new"] {
                    async {
                        info!("handling");
                        tokio::spawn(
                            async {
                                async { info!("priced") }
                                    .instrument(tracing::info_span!("compute_metric"))
                                    .await;
                            }
                            .in_current_span(),
                        )
                        .await
                        .unwrap();
                    }
                    .instrument(tracing::info_span!(parent: None, "processor", processor = name))
                    .await;
                }
                info!("outside processor");
            });
        });
        let output = String::from_utf8(buffer.0.lock().unwrap().clone()).unwrap();
        for name in ["risk_current", "risk_new"] {
            assert!(
                output.contains(&format!("processor{{processor=\"{name}\"}}: handling")),
                "{output}"
            );
            assert!(
                output.contains(&format!("processor=\"{name}\": compute_metric: priced")),
                "{output}"
            );
        }
        let outside = output
            .lines()
            .find(|line| line.contains("outside processor"))
            .unwrap();
        assert!(!outside.contains("processor="), "{outside}");
    }
}
