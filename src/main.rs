mod client;
mod config;
mod control;
mod daemon;
mod gui;
mod server;

pub(crate) const PORT: u16 = 24800;

fn main() {
    if std::env::args().skip(1).any(|arg| arg == "--daemon") {
        run_daemon();
    } else if let Err(error) = gui::run() {
        eprintln!("Conduit GUI error: {error}");
        std::process::exit(1);
    }
}

fn run_daemon() {
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("[Daemon] Failed to create runtime: {error}");
            std::process::exit(1);
        }
    };

    if let Err(error) = runtime.block_on(daemon::run()) {
        eprintln!("[Daemon] {error}");
        std::process::exit(1);
    }
}
