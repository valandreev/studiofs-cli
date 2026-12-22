//! Tray actions that do not depend on the state of any mount.
use tray_icon::menu::{Menu, MenuEvent, MenuItem};

const OPEN_DASHBOARD: &str = "open-dashboard";

/// Build on the thread that owns the tray icon.
pub(super) fn build() -> anyhow::Result<Menu> {
    let menu = Menu::new();
    menu.append(&MenuItem::with_id(
        OPEN_DASHBOARD,
        "Open Dashboard",
        true,
        None,
    ))?;
    MenuEvent::set_event_handler(Some(|event: MenuEvent| {
        if event.id() == OPEN_DASHBOARD {
            open_dashboard();
        }
    }));
    Ok(menu)
}

/// The only action of the icon. Never called by a mount.
pub(super) fn open_dashboard() {
    // Starting the service can take seconds; the UI thread must not wait.
    let opened = std::thread::Builder::new()
        .name("studiofs-tray-dashboard".into())
        .spawn(crate::cli::dashboard::open_from_tray);
    if let Err(error) = opened {
        tracing::warn!(%error, "could not open the dashboard");
    }
}
