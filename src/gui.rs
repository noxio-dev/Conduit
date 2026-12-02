use std::sync::mpsc::{self, Receiver};
use std::time::{Duration, Instant};

use eframe::egui;
use egui::{Color32, RichText};

use crate::PORT;
use crate::config::{self, Config};
use crate::control::{self, ClientInfo, ConnectionInfo, Role, Status};
use crate::daemon;

const OK_GREEN: Color32 = Color32::from_rgb(80, 190, 110);
const WARN_AMBER: Color32 = Color32::from_rgb(225, 175, 70);
const ERROR_RED: Color32 = Color32::from_rgb(230, 100, 100);

pub fn run() -> eframe::Result {
    let config = match config::load() {
        Ok(config) => config,
        Err(error) => {
            eprintln!("Failed to load configuration: {error}");
            None
        }
    };

    let options = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default()
            .with_inner_size([780.0, 560.0])
            .with_min_inner_size([640.0, 460.0]),
        ..Default::default()
    };

    eframe::run_native(
        "Conduit",
        options,
        Box::new(move |_cc| Ok(Box::new(ConduitApp::new(config)))),
    )
}

struct ConduitApp {
    config: Option<Config>,
    screen: Screen,
    status: Option<Status>,
    status_error: Option<String>,
    status_rx: Receiver<Result<Status, String>>,
    daemon_error: Option<String>,
    daemon_starting: Option<Instant>,
    wizard: Wizard,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Screen {
    Setup,
    Starting { started: Instant },
    Dashboard,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Step {
    ChooseRole,
    Client,
    Server,
}

struct Wizard {
    step: Step,
    server_ip: String,
    error: Option<String>,
    interfaces: Vec<(String, String)>,
}

impl Default for Wizard {
    fn default() -> Self {
        Self {
            step: Step::ChooseRole,
            server_ip: String::new(),
            error: None,
            interfaces: Vec::new(),
        }
    }
}

impl ConduitApp {
    fn new(config: Option<Config>) -> Self {
        let (tx, rx) = mpsc::channel();

        // Poll the local control endpoint without blocking the UI thread.
        std::thread::spawn(move || {
            loop {
                let result = control::query_status();

                if tx.send(result).is_err() {
                    break;
                }

                std::thread::sleep(Duration::from_secs(1));
            }
        });

        let screen = if config.is_some() {
            Screen::Dashboard
        } else {
            Screen::Setup
        };

        let mut app = Self {
            config,
            screen,
            status: None,
            status_error: None,
            status_rx: rx,
            daemon_error: None,
            daemon_starting: None,
            wizard: Wizard::default(),
        };

        if app.config.is_some() {
            app.ensure_daemon();
        }

        app
    }

    fn drain_status(&mut self) {
        while let Ok(result) = self.status_rx.try_recv() {
            match result {
                Ok(status) => {
                    self.status = Some(status);
                    self.status_error = None;
                    self.daemon_starting = None;
                }
                Err(error) => {
                    self.status = None;
                    self.status_error = Some(error);
                }
            }
        }
    }

    fn ensure_daemon(&mut self) {
        match control::query_status() {
            Ok(status) => {
                self.status = Some(status);
                self.status_error = None;
                self.daemon_starting = None;
                return;
            }
            Err(_) => {
                self.daemon_starting = Some(Instant::now());
            }
        }

        match daemon::spawn_background() {
            Ok(()) => self.daemon_error = None,
            Err(error) => {
                self.daemon_starting = None;
                self.daemon_error = Some(format!("Could not start the daemon: {error}"));
            }
        }
    }

    fn start_daemon(&mut self, config: Config) {
        self.wizard.error = None;

        if let Err(error) = config::save(&config) {
            self.wizard.error = Some(error);
            return;
        }

        match daemon::spawn_background() {
            Ok(()) => {
                self.config = Some(config);
                self.status = None;
                self.status_error = None;
                self.daemon_error = None;
                self.daemon_starting = Some(Instant::now());
                self.screen = Screen::Starting {
                    started: Instant::now(),
                };
            }
            Err(error) => {
                self.wizard.error = Some(format!("Could not start the daemon: {error}"));
            }
        }
    }

    fn setup_ui(&mut self, ui: &mut egui::Ui) {
        egui::CentralPanel::default().show(ui, |ui| {
            ui.vertical_centered(|ui| {
                ui.add_space(18.0);
                ui.heading(RichText::new("Conduit").size(34.0).strong());
                ui.label("Share one keyboard and mouse between machines.");
                ui.add_space(24.0);
            });

            match self.wizard.step {
                Step::ChooseRole => self.role_choice_ui(ui),
                Step::Client => self.client_setup_ui(ui),
                Step::Server => self.server_setup_ui(ui),
            }
        });
    }

    fn role_choice_ui(&mut self, ui: &mut egui::Ui) {
        ui.vertical_centered(|ui| {
            ui.label(RichText::new("How should this machine run?").size(18.0));
            ui.add_space(18.0);

            ui.horizontal(|ui| {
                if ui
                    .add_sized(
                        [180.0, 56.0],
                        egui::Button::new(RichText::new("Server").size(18.0)),
                    )
                    .clicked()
                {
                    self.enter_server_setup();
                }

                if ui
                    .add_sized(
                        [180.0, 56.0],
                        egui::Button::new(RichText::new("Client").size(18.0)),
                    )
                    .clicked()
                {
                    self.wizard.step = Step::Client;
                    self.wizard.error = None;
                }
            });

            ui.add_space(16.0);
            ui.label("The server waits for clients. A client connects to a server.");
        });
    }

    fn enter_server_setup(&mut self) {
        self.wizard.step = Step::Server;
        self.wizard.error = None;
        self.wizard.interfaces = local_ip_address::list_afinet_netifas()
            .unwrap_or_default()
            .into_iter()
            .filter(|(_, ip)| ip.is_ipv4() && !ip.is_loopback() && !ip.is_unspecified())
            .map(|(name, ip)| (name, ip.to_string()))
            .collect();
    }

    fn client_setup_ui(&mut self, ui: &mut egui::Ui) {
        ui.vertical_centered(|ui| {
            ui.label(RichText::new("Client setup").size(20.0).strong());
            ui.add_space(10.0);
            ui.label("Enter the IP address of the Conduit server:");

            let response = ui.add(
                egui::TextEdit::singleline(&mut self.wizard.server_ip)
                    .hint_text("192.168.1.42")
                    .desired_width(280.0),
            );

            let submit = response.lost_focus()
                && ui.input(|input| input.key_pressed(egui::Key::Enter))
                && !self.wizard.server_ip.trim().is_empty();

            if submit {
                self.start_client();
            }

            if let Some(error) = &self.wizard.error {
                ui.add_space(8.0);
                ui.colored_label(ERROR_RED, error);
            }

            ui.add_space(16.0);

            ui.horizontal(|ui| {
                if ui.button("Back").clicked() {
                    self.wizard.step = Step::ChooseRole;
                    self.wizard.error = None;
                }

                if ui.add(egui::Button::new("Start client")).clicked() {
                    self.start_client();
                }
            });
        });
    }

    fn server_setup_ui(&mut self, ui: &mut egui::Ui) {
        ui.vertical_centered(|ui| {
            ui.label(RichText::new("Server setup").size(20.0).strong());
            ui.add_space(10.0);
            ui.label("Clients can connect using one of these addresses:");
            ui.add_space(10.0);

            if self.wizard.interfaces.is_empty() {
                ui.colored_label(WARN_AMBER, "No local IPv4 address found.");
            } else {
                for (name, ip) in &self.wizard.interfaces {
                    ui.monospace(format!("{ip}:{PORT}    ({name})"));
                }
            }

            ui.add_space(8.0);
            ui.label(format!("TCP and UDP use port {PORT}."));

            if let Some(error) = &self.wizard.error {
                ui.add_space(8.0);
                ui.colored_label(ERROR_RED, error);
            }

            ui.add_space(18.0);

            ui.horizontal(|ui| {
                if ui.button("Back").clicked() {
                    self.wizard.step = Step::ChooseRole;
                    self.wizard.error = None;
                }

                if ui
                    .add_sized([120.0, 32.0], egui::Button::new("OK"))
                    .clicked()
                {
                    self.start_server();
                }
            });
        });
    }

    fn start_client(&mut self) {
        match config::normalize_server_addr(&self.wizard.server_ip) {
            Ok(server_addr) => {
                let config = Config {
                    role: Role::Client,
                    server_addr: Some(server_addr),
                };

                self.start_daemon(config);
            }
            Err(error) => self.wizard.error = Some(error),
        }
    }

    fn start_server(&mut self) {
        let config = Config {
            role: Role::Server,
            server_addr: None,
        };

        self.start_daemon(config);
    }

    fn starting_ui(&mut self, ui: &mut egui::Ui) {
        if let Some(status) = &self.status
            && self.config.as_ref().map(|config| config.role) == Some(status.role)
        {
            // Setup is complete: close this window, the daemon keeps running.
            ui.ctx().send_viewport_cmd(egui::ViewportCommand::Close);
            return;
        }

        let elapsed = match self.screen {
            Screen::Starting { started } => started.elapsed(),
            _ => Duration::ZERO,
        };

        let mut retry = false;
        let mut open_dashboard = false;

        egui::CentralPanel::default().show(ui, |ui| {
            ui.vertical_centered(|ui| {
                ui.add_space(90.0);
                ui.heading(RichText::new("Starting Conduit").size(26.0).strong());
                ui.add_space(14.0);
                ui.spinner();
                ui.add_space(8.0);
                ui.label("Launching the background daemon...");
                ui.add_space(16.0);

                if elapsed > Duration::from_secs(5) {
                    ui.colored_label(
                        WARN_AMBER,
                        format!(
                            "The daemon is taking longer than expected ({}s).",
                            elapsed.as_secs()
                        ),
                    );

                    if let Some(error) = &self.status_error {
                        ui.colored_label(ERROR_RED, error);
                    }

                    ui.add_space(10.0);

                    ui.horizontal(|ui| {
                        if ui.button("Retry").clicked() {
                            retry = true;
                        }

                        if ui.button("Open dashboard").clicked() {
                            open_dashboard = true;
                        }
                    });
                }
            });
        });

        if retry {
            self.ensure_daemon();
            self.screen = Screen::Starting {
                started: Instant::now(),
            };
        }

        if open_dashboard {
            self.screen = Screen::Dashboard;
        }
    }

    fn dashboard_ui(&mut self, ui: &mut egui::Ui) {
        let status = self.status.clone();
        let mut refresh = false;
        let mut start_daemon = false;

        egui::CentralPanel::default().show(ui, |ui| {
            ui.horizontal(|ui| {
                ui.heading(RichText::new("Conduit").size(26.0).strong());
                ui.add_space(8.0);

                if let Some(config) = &self.config {
                    ui.label(RichText::new(config.role.label()).size(16.0).weak());
                }

                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    if ui.button("Refresh").clicked() {
                        refresh = true;
                    }

                    match &status {
                        Some(_) => {
                            ui.colored_label(OK_GREEN, "Daemon online");
                        }
                        None => {
                            ui.colored_label(ERROR_RED, "Daemon offline");
                        }
                    }
                });
            });

            ui.separator();
            ui.add_space(8.0);

            if let Some(error) = &self.daemon_error {
                ui.colored_label(ERROR_RED, error);
                ui.add_space(6.0);
            }

            match &status {
                Some(status) => match &status.connection {
                    ConnectionInfo::Server {
                        listen_addr,
                        clients,
                    } => server_dashboard(ui, status, listen_addr, clients),

                    ConnectionInfo::Client {
                        server_addr,
                        connected,
                        ping_ms,
                        server_version,
                        error,
                    } => client_dashboard(
                        ui,
                        status,
                        server_addr,
                        *connected,
                        *ping_ms,
                        server_version.as_deref(),
                        error.as_deref(),
                    ),
                },

                None => {
                    let starting = self
                        .daemon_starting
                        .is_some_and(|started| started.elapsed() < Duration::from_secs(6));

                    ui.vertical_centered(|ui| {
                        ui.add_space(40.0);

                        if starting {
                            ui.spinner();
                            ui.label("Starting the Conduit daemon...");
                        } else {
                            ui.colored_label(ERROR_RED, "The Conduit daemon is not running.");

                            if let Some(error) = &self.status_error {
                                ui.label(error);
                            }

                            ui.add_space(8.0);

                            if ui.button("Start daemon").clicked() {
                                start_daemon = true;
                            }
                        }
                    });
                }
            }

            ui.add_space(12.0);
            ui.separator();
            ui.label(
                RichText::new(
                    "The daemon keeps running in the background. Closing this window does not stop it.",
                )
                .small()
                .weak(),
            );
        });

        if refresh {
            match control::query_status() {
                Ok(status) => {
                    self.status = Some(status);
                    self.status_error = None;
                    self.daemon_starting = None;
                }
                Err(error) => {
                    self.status_error = Some(error);
                }
            }
        }

        if start_daemon {
            self.ensure_daemon();
        }
    }
}

impl eframe::App for ConduitApp {
    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        self.drain_status();

        match self.screen {
            Screen::Setup => self.setup_ui(ui),

            Screen::Starting { .. } => {
                ui.ctx().request_repaint_after(Duration::from_millis(200));
                self.starting_ui(ui);
            }

            Screen::Dashboard => {
                ui.ctx().request_repaint_after(Duration::from_millis(500));
                self.dashboard_ui(ui);
            }
        }
    }
}

fn server_dashboard(ui: &mut egui::Ui, status: &Status, listen_addr: &str, clients: &[ClientInfo]) {
    ui.horizontal(|ui| {
        ui.label(RichText::new("Server").size(20.0).strong());
        ui.label(format!("Listening on {listen_addr}"));
        ui.label(format!("Uptime {}", format_duration(status.uptime_secs)));
        ui.label(format!("{} client(s)", clients.len()));
    });

    ui.add_space(10.0);

    if clients.is_empty() {
        ui.label("No clients connected. Start Conduit on another machine and choose Client.");
        return;
    }

    egui::Grid::new("server_clients")
        .num_columns(6)
        .striped(true)
        .spacing([18.0, 8.0])
        .show(ui, |ui| {
            ui.strong("Client");
            ui.strong("IP address");
            ui.strong("OS");
            ui.strong("Ping");
            ui.strong("UDP");
            ui.strong("Connected");
            ui.end_row();

            for client in clients {
                ui.monospace(format!("#{}", client.id));
                ui.monospace(&client.address);
                ui.label(&client.os);
                ui.label(format_ping(client.ping_ms));
                ui.label(if client.udp_registered {
                    "registered"
                } else {
                    "pending"
                });
                ui.label(format_duration(client.connected_secs));
                ui.end_row();
            }
        });
}

fn client_dashboard(
    ui: &mut egui::Ui,
    status: &Status,
    server_addr: &str,
    connected: bool,
    ping_ms: Option<u64>,
    server_version: Option<&str>,
    error: Option<&str>,
) {
    ui.horizontal(|ui| {
        ui.label(RichText::new("Client").size(20.0).strong());

        if connected {
            ui.colored_label(OK_GREEN, "Connected");
        } else {
            ui.colored_label(WARN_AMBER, "Reconnecting");
        }

        ui.label(format!("Uptime {}", format_duration(status.uptime_secs)));
    });

    ui.add_space(10.0);

    egui::Grid::new("client_status")
        .num_columns(2)
        .spacing([20.0, 8.0])
        .show(ui, |ui| {
            ui.strong("Server");
            ui.monospace(server_addr);
            ui.end_row();

            ui.strong("Server version");
            ui.label(server_version.unwrap_or("-"));
            ui.end_row();

            ui.strong("Ping");
            ui.label(format_ping(ping_ms));
            ui.end_row();

            ui.strong("UDP");
            ui.label(if connected {
                "registered"
            } else {
                "waiting for connection"
            });
            ui.end_row();
        });

    if let Some(error) = error {
        ui.add_space(10.0);
        ui.colored_label(ERROR_RED, error);
    }
}

fn format_duration(seconds: u64) -> String {
    let hours = seconds / 3600;
    let minutes = (seconds % 3600) / 60;
    let seconds = seconds % 60;

    if hours > 0 {
        format!("{hours}h {minutes:02}m")
    } else if minutes > 0 {
        format!("{minutes}m {seconds:02}s")
    } else {
        format!("{seconds}s")
    }
}

fn format_ping(ping_ms: Option<u64>) -> String {
    match ping_ms {
        Some(ping_ms) => format!("{ping_ms} ms"),
        None => "-".to_string(),
    }
}
