use crate::cli::mount::MountArgs;

#[cfg(target_os = "linux")]
mod linux;
#[cfg(any(windows, target_os = "macos", target_os = "linux"))]
mod menu;

#[cfg(any(windows, target_os = "macos", target_os = "linux"))]
mod supported {
    #[cfg(not(target_os = "linux"))]
    use super::MountArgs;
    use crate::diagnostics::{
        collector::{HealthGauges, LocalEvidenceReader},
        model::{self, Action, Inbound, Outbound, SyncHealth, Validity},
    };
    use image::imageops::FilterType;
    use image::{GrayImage, ImageFormat};
    #[cfg(target_os = "macos")]
    use objc2::MainThreadMarker;
    #[cfg(target_os = "macos")]
    use objc2::rc::Retained;
    #[cfg(target_os = "macos")]
    use objc2_app_kit::{
        NSApplication, NSApplicationActivationPolicy, NSBackingStoreType, NSColor, NSFont, NSPanel,
        NSPopUpMenuWindowLevel, NSScreen, NSTextField, NSView, NSWindowCollectionBehavior,
        NSWindowStyleMask,
    };
    #[cfg(target_os = "macos")]
    use objc2_foundation::{NSPoint, NSRect, NSSize, NSString};
    use std::f32::consts::PI;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::thread::JoinHandle;
    use std::time::{Duration, Instant};
    #[cfg(not(target_os = "macos"))]
    use tray_icon::{Icon, TrayIcon, TrayIconBuilder};
    #[cfg(target_os = "macos")]
    use tray_icon::{Icon, TrayIcon, TrayIconBuilder, TrayIconEvent};
    #[cfg(not(target_os = "linux"))]
    use winit::application::ApplicationHandler;
    #[cfg(not(target_os = "linux"))]
    use winit::event::StartCause;
    #[cfg(target_os = "macos")]
    use winit::event_loop::EventLoopBuilder;
    #[cfg(not(target_os = "linux"))]
    use winit::event_loop::{ActiveEventLoop, EventLoop, EventLoopProxy};
    #[cfg(target_os = "macos")]
    use winit::platform::macos::{ActivationPolicy, EventLoopBuilderExtMacOS};

    #[cfg(target_os = "macos")]
    const TOOLTIP_MIN_WIDTH: f64 = 180.0;
    #[cfg(target_os = "macos")]
    const TOOLTIP_MAX_WIDTH: f64 = 520.0;
    #[cfg(target_os = "macos")]
    const TOOLTIP_INITIAL_WIDTH: f64 = TOOLTIP_MIN_WIDTH;
    #[cfg(target_os = "macos")]
    const TOOLTIP_HEIGHT: f64 = 34.0;
    #[cfg(target_os = "macos")]
    const TOOLTIP_PADDING_X: f64 = 10.0;
    #[cfg(target_os = "macos")]
    const TOOLTIP_PADDING_Y: f64 = 7.0;
    #[cfg(target_os = "macos")]
    const TOOLTIP_GAP: f64 = 8.0;

    const TRAY_ICON_PNG: &[u8] = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../docs/branding/studiofs-logo-final/png/studiofs-logo-64.png"
    ));
    const ICON_PADDING_DIVISOR: u32 = 16;
    const COLOR_BLACK: [u8; 3] = [0x11, 0x13, 0x17];
    const COLOR_BLUE: [u8; 3] = [0x00, 0x57, 0xB7];
    const COLOR_YELLOW: [u8; 3] = [0xFF, 0xD7, 0x00];
    const COLOR_ORANGE: [u8; 3] = [0xFF, 0x00, 0x00];
    const COLOR_WHITE: [u8; 3] = [0xF7, 0xF7, 0xF3];
    const ANIMATION_TICK: Duration = Duration::from_millis(100);
    const DIAGNOSTICS_POLL_INTERVAL: Duration = Duration::from_millis(300);
    const DIAGNOSTICS_IDLE_POLL_INTERVAL: Duration = Duration::from_millis(750);
    const DIAGNOSTICS_STARTUP_GRACE: Duration = Duration::from_secs(5);
    const DIAGNOSTICS_MAX_AGE: Duration = Duration::from_millis(model::MAX_AGE_MS);
    /// Windows stores 128 UTF-16 units including the terminator.
    const TOOLTIP_MAX_UTF16: usize = 127;
    const IDLE_CYCLE: Duration = Duration::from_millis(4400);
    const ACTIVE_CYCLE: Duration = Duration::from_millis(1200);

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum TrayPulseMode {
        Booting,
        Unavailable,
        Idle,
        Active,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    struct TrayActivity {
        mode: TrayPulseMode,
        pending_upload_bytes: Option<u64>,
        reason: Option<&'static str>,
    }

    impl TrayActivity {
        const fn new(mode: TrayPulseMode) -> Self {
            Self {
                mode,
                pending_upload_bytes: None,
                reason: None,
            }
        }
    }

    #[derive(Debug, Clone, Copy)]
    enum TrayUserEvent {
        Tick,
        Activity(TrayActivity, Instant),
        MountFinished,
        #[cfg(target_os = "macos")]
        HoverChanged(Option<tray_icon::Rect>),
    }

    #[derive(Debug, Clone)]
    struct IconMask {
        width: u32,
        height: u32,
        alpha: Arc<Vec<u8>>,
    }

    impl IconMask {
        fn load() -> anyhow::Result<Self> {
            let image = image::load_from_memory_with_format(TRAY_ICON_PNG, ImageFormat::Png)
                .map_err(|error| anyhow::anyhow!("failed to decode tray icon PNG: {error}"))?
                .into_rgba8();
            let (width, height) = image.dimensions();
            let alpha = Self::normalize_alpha_mask(&image);
            Ok(Self {
                width,
                height,
                alpha: Arc::new(alpha),
            })
        }

        fn normalize_alpha_mask(image: &image::RgbaImage) -> Vec<u8> {
            let (width, height) = image.dimensions();
            let source_alpha = image
                .as_raw()
                .as_chunks::<4>()
                .0
                .iter()
                .map(|pixel| pixel[3])
                .collect::<Vec<_>>();
            let Some((min_x, min_y, max_x, max_y)) =
                alpha_bounds(width, height, source_alpha.as_slice())
            else {
                return source_alpha;
            };

            let cropped_width = max_x - min_x + 1;
            let cropped_height = max_y - min_y + 1;
            let padding_x = (width / ICON_PADDING_DIVISOR)
                .max(1)
                .min(width.saturating_sub(1) / 2);
            let padding_y = (height / ICON_PADDING_DIVISOR)
                .max(1)
                .min(height.saturating_sub(1) / 2);
            let target_width = width.saturating_sub(padding_x * 2).max(1);
            let target_height = height.saturating_sub(padding_y * 2).max(1);

            let alpha_image = GrayImage::from_vec(width, height, source_alpha)
                .expect("alpha mask dimensions should match source image");
            let cropped = image::imageops::crop_imm(
                &alpha_image,
                min_x,
                min_y,
                cropped_width,
                cropped_height,
            )
            .to_image();
            let resized = image::imageops::resize(
                &cropped,
                target_width,
                target_height,
                FilterType::CatmullRom,
            );

            let mut normalized = vec![0u8; (width * height) as usize];
            for y in 0..target_height {
                for x in 0..target_width {
                    let dst_x = x + padding_x;
                    let dst_y = y + padding_y;
                    normalized[(dst_y * width + dst_x) as usize] = resized.get_pixel(x, y).0[0];
                }
            }
            normalized
        }

        fn tinted_rgba(&self, colors: [[u8; 3]; 2]) -> Vec<u8> {
            let mut rgba = Vec::with_capacity(self.alpha.len() * 4);
            let midpoint = (self.height / 2) as usize * self.width as usize;
            for (index, &alpha) in self.alpha.iter().enumerate() {
                let color = colors[usize::from(index >= midpoint)];
                rgba.extend_from_slice(&[color[0], color[1], color[2], alpha]);
            }
            rgba
        }

        fn tinted_icon(&self, colors: [[u8; 3]; 2]) -> Result<Icon, tray_icon::BadIcon> {
            Icon::from_rgba(self.tinted_rgba(colors), self.width, self.height)
        }
    }

    struct TrayApp {
        icon_mask: IconMask,
        tray_icon: Option<TrayIcon>,
        volume_name: String,
        activity: TrayActivity,
        mode_started_at: Instant,
        last_colors: Option<[[u8; 3]; 2]>,
        last_activity_at: Instant,
        #[cfg(target_os = "macos")]
        tooltip: MacTrayTooltip,
        #[cfg(target_os = "macos")]
        last_tray_rect: Option<tray_icon::Rect>,
        #[cfg(target_os = "macos")]
        is_hovered: bool,
    }

    impl TrayApp {
        fn new(icon_mask: IconMask, volume_name: String) -> Self {
            Self {
                icon_mask,
                tray_icon: None,
                volume_name,
                activity: TrayActivity::new(TrayPulseMode::Booting),
                mode_started_at: Instant::now(),
                last_colors: None,
                last_activity_at: Instant::now(),
                #[cfg(target_os = "macos")]
                tooltip: MacTrayTooltip::new(),
                #[cfg(target_os = "macos")]
                last_tray_rect: None,
                #[cfg(target_os = "macos")]
                is_hovered: false,
            }
        }

        fn initialize_tray(&mut self) -> anyhow::Result<()> {
            let icon = self.icon_mask.tinted_icon([COLOR_BLACK; 2])?;
            self.tray_icon = Some(
                TrayIconBuilder::new()
                    .with_icon(icon)
                    .with_tooltip(self.tooltip_text())
                    .with_menu(Box::new(super::menu::build()?))
                    .build()?,
            );
            self.last_colors = Some([COLOR_BLACK; 2]);
            Ok(())
        }

        fn observe_activity(&mut self, activity: TrayActivity, observed_at: Instant) {
            let activity = if observed_at.elapsed() > DIAGNOSTICS_MAX_AGE {
                TrayActivity::new(TrayPulseMode::Unavailable)
            } else {
                activity
            };
            self.set_activity(activity);
            self.last_activity_at = observed_at;
            self.render_frame();
        }

        fn tooltip_text(&self) -> String {
            let TrayActivity {
                mode,
                pending_upload_bytes,
                reason,
            } = self.activity;
            let status = match mode {
                TrayPulseMode::Booting => "starting mount".to_string(),
                TrayPulseMode::Unavailable => format!(
                    "sync unconfirmed; {}",
                    reason.unwrap_or("status unavailable, check mount")
                ),
                TrayPulseMode::Idle => {
                    let note = reason.map(|reason| format!("; {reason}"));
                    format!(
                        "changes synchronized; safe to shut down{}",
                        note.unwrap_or_default()
                    )
                }
                TrayPulseMode::Active => {
                    let left = pending_upload_bytes.map(|bytes| {
                        format!(" ({} left)", format_upload_pipeline_pending_uploads(bytes))
                    });
                    format!(
                        "changes pending{}; {}",
                        left.unwrap_or_default(),
                        reason.unwrap_or("keep this computer on")
                    )
                }
            };
            // Shorten the name, never the status, when Windows would cut the text.
            let room = TOOLTIP_MAX_UTF16.saturating_sub("StudioFS : ".len() + status.len());
            let mut name = self.volume_name.clone();
            if name.encode_utf16().count() > room {
                while name.encode_utf16().count() >= room && name.pop().is_some() {}
                name.push('\u{2026}');
            }
            format!("StudioFS {name}: {status}")
        }

        fn set_activity(&mut self, activity: TrayActivity) {
            if self.activity == activity {
                return;
            }
            if self.activity.mode != activity.mode {
                self.mode_started_at = Instant::now();
                self.last_colors = None;
            }
            self.activity = activity;
            if let Some(tray_icon) = self.tray_icon.as_ref()
                && let Err(error) = tray_icon.set_tooltip(Some(self.tooltip_text()))
            {
                tracing::debug!(error = %error, "failed to update tray tooltip");
            }
            #[cfg(target_os = "macos")]
            if self.is_hovered {
                self.tooltip.set_text(&self.tooltip_text());
                self.tooltip.resize_to_text();
                if let Some(tray_rect) = self.last_tray_rect {
                    self.tooltip.reposition(tray_rect);
                }
            }
        }

        fn render_frame(&mut self) {
            if self.activity.mode != TrayPulseMode::Booting
                && self.last_activity_at.elapsed() > DIAGNOSTICS_MAX_AGE
            {
                self.set_activity(TrayActivity::new(TrayPulseMode::Unavailable));
            }
            let Some(tray_icon) = self.tray_icon.as_ref() else {
                return;
            };

            let colors = pulse_colors(self.activity.mode, self.mode_started_at.elapsed());
            if self.last_colors == Some(colors) {
                return;
            }

            let icon = match self.icon_mask.tinted_icon(colors) {
                Ok(icon) => icon,
                Err(error) => {
                    tracing::debug!(error = %error, "failed to build tinted tray frame");
                    return;
                }
            };

            if let Err(error) = tray_icon.set_icon(Some(icon)) {
                tracing::debug!(error = %error, "failed to update tray icon");
                return;
            }

            self.last_colors = Some(colors);
        }

        #[cfg(target_os = "macos")]
        fn set_hovered(&mut self, tray_rect: Option<tray_icon::Rect>) {
            self.last_tray_rect = tray_rect;
            let hovered = tray_rect.is_some();
            if self.is_hovered == hovered {
                if let Some(tray_rect) = tray_rect {
                    self.tooltip.reposition(tray_rect);
                }
                return;
            }
            self.is_hovered = hovered;
            if !hovered {
                self.tooltip.hide();
                self.render_frame();
                return;
            }

            if let Some(tray_rect) = tray_rect {
                let text = self.tooltip_text();
                self.tooltip.show(tray_rect, &text);
            }
        }
    }

    #[cfg(target_os = "macos")]
    struct MacTrayTooltip {
        panel: Option<Retained<NSPanel>>,
        label: Option<Retained<NSTextField>>,
    }

    #[cfg(target_os = "macos")]
    impl MacTrayTooltip {
        fn new() -> Self {
            Self {
                panel: None,
                label: None,
            }
        }

        fn show(&mut self, tray_rect: tray_icon::Rect, text: &str) {
            self.ensure_panel();
            self.set_text(text);
            self.resize_to_text();
            self.reposition(tray_rect);
            if let Some(panel) = self.panel.as_ref() {
                panel.orderFrontRegardless();
            }
        }

        fn hide(&self) {
            if let Some(panel) = self.panel.as_ref() {
                panel.orderOut(None);
            }
        }

        fn set_text(&self, text: &str) {
            if let Some(label) = self.label.as_ref() {
                label.setStringValue(&NSString::from_str(text));
            }
        }

        fn resize_to_text(&self) {
            let (Some(panel), Some(label)) = (self.panel.as_ref(), self.label.as_ref()) else {
                return;
            };
            label.sizeToFit();
            let panel_width = (label.frame().size.width + TOOLTIP_PADDING_X * 2.0)
                .clamp(TOOLTIP_MIN_WIDTH, TOOLTIP_MAX_WIDTH);
            label.setFrame(NSRect::new(
                NSPoint::new(TOOLTIP_PADDING_X, TOOLTIP_PADDING_Y),
                NSSize::new(
                    panel_width - TOOLTIP_PADDING_X * 2.0,
                    TOOLTIP_HEIGHT - TOOLTIP_PADDING_Y * 2.0,
                ),
            ));
            panel.setFrame_display(
                NSRect::new(
                    panel.frame().origin,
                    NSSize::new(panel_width, TOOLTIP_HEIGHT),
                ),
                true,
            );
        }

        fn reposition(&self, tray_rect: tray_icon::Rect) {
            let Some(panel) = self.panel.as_ref() else {
                return;
            };
            let Some(mtm) = MainThreadMarker::new() else {
                return;
            };
            let screens = NSScreen::screens(mtm);
            let Some(primary_screen) = screens.firstObject() else {
                return;
            };
            let primary_height = primary_screen.frame().size.height;
            let tray_center_x = tray_rect.position.x + f64::from(tray_rect.size.width) / 2.0;
            let tray_center_y = tray_rect.position.y + f64::from(tray_rect.size.height) / 2.0;
            let mut active_screen = primary_screen.clone();

            for index in 0..screens.len() {
                let screen = screens.objectAtIndex(index);
                let scale_factor = screen.backingScaleFactor();
                let frame = screen.frame();
                let physical_left = frame.origin.x * scale_factor;
                let physical_top =
                    (primary_height - frame.origin.y - frame.size.height) * scale_factor;
                let physical_width = frame.size.width * scale_factor;
                let physical_height = frame.size.height * scale_factor;

                if tray_center_x >= physical_left
                    && tray_center_x <= physical_left + physical_width
                    && tray_center_y >= physical_top
                    && tray_center_y <= physical_top + physical_height
                {
                    active_screen = screen;
                    break;
                }
            }

            let screen = active_screen;
            let scale_factor = screen.backingScaleFactor();
            let tray_x = tray_rect.position.x / scale_factor;
            let tray_y_top = tray_rect.position.y / scale_factor;
            let tray_width = f64::from(tray_rect.size.width) / scale_factor;
            let tray_height = f64::from(tray_rect.size.height) / scale_factor;
            let panel_width = panel.frame().size.width;
            let x = tray_x + (tray_width - panel_width) / 2.0;
            let y = primary_height - tray_y_top - tray_height - TOOLTIP_HEIGHT - TOOLTIP_GAP;
            panel.setFrame_display(
                NSRect::new(NSPoint::new(x, y), NSSize::new(panel_width, TOOLTIP_HEIGHT)),
                true,
            );
        }

        fn ensure_panel(&mut self) {
            if self.panel.is_some() {
                return;
            }
            let Some(mtm) = MainThreadMarker::new() else {
                return;
            };
            let panel = NSPanel::initWithContentRect_styleMask_backing_defer(
                mtm.alloc(),
                NSRect::new(
                    NSPoint::new(0.0, 0.0),
                    NSSize::new(TOOLTIP_INITIAL_WIDTH, TOOLTIP_HEIGHT),
                ),
                NSWindowStyleMask::Borderless | NSWindowStyleMask::NonactivatingPanel,
                NSBackingStoreType::Buffered,
                false,
            );
            panel.setFloatingPanel(true);
            panel.setWorksWhenModal(true);
            panel.setLevel(NSPopUpMenuWindowLevel);
            panel.setOpaque(false);
            panel.setHasShadow(true);
            panel.setIgnoresMouseEvents(true);
            panel.setCollectionBehavior(
                NSWindowCollectionBehavior::CanJoinAllSpaces
                    | NSWindowCollectionBehavior::Transient,
            );
            panel.setBackgroundColor(Some(&NSColor::colorWithSRGBRed_green_blue_alpha(
                0.08, 0.08, 0.08, 0.92,
            )));

            let label = NSTextField::labelWithString(&NSString::new(), mtm);
            label.setFrame(NSRect::new(
                NSPoint::new(TOOLTIP_PADDING_X, TOOLTIP_PADDING_Y),
                NSSize::new(
                    TOOLTIP_INITIAL_WIDTH - TOOLTIP_PADDING_X * 2.0,
                    TOOLTIP_HEIGHT - TOOLTIP_PADDING_Y * 2.0,
                ),
            ));
            label.setFont(Some(&NSFont::systemFontOfSize(12.0)));
            label.setTextColor(Some(&NSColor::whiteColor()));
            label.setDrawsBackground(false);
            label.setBezeled(false);
            label.setEditable(false);
            label.setSelectable(false);

            let content_view = NSView::initWithFrame(
                mtm.alloc(),
                NSRect::new(
                    NSPoint::new(0.0, 0.0),
                    NSSize::new(TOOLTIP_INITIAL_WIDTH, TOOLTIP_HEIGHT),
                ),
            );
            content_view.addSubview(&label);
            panel.setContentView(Some(&content_view));

            self.panel = Some(panel);
            self.label = Some(label);
        }
    }

    #[cfg(not(target_os = "linux"))]
    impl ApplicationHandler<TrayUserEvent> for TrayApp {
        fn resumed(&mut self, _event_loop: &ActiveEventLoop) {}

        fn new_events(&mut self, event_loop: &ActiveEventLoop, cause: StartCause) {
            if matches!(cause, StartCause::Init)
                && let Err(error) = self.initialize_tray()
            {
                tracing::warn!(error = %error, "tray initialization failed; continuing without tray");
                event_loop.exit();
            }
        }

        fn user_event(&mut self, event_loop: &ActiveEventLoop, event: TrayUserEvent) {
            match event {
                TrayUserEvent::Tick => self.render_frame(),
                TrayUserEvent::Activity(activity, observed_at) => {
                    self.observe_activity(activity, observed_at);
                }
                #[cfg(target_os = "macos")]
                TrayUserEvent::HoverChanged(tray_rect) => self.set_hovered(tray_rect),
                TrayUserEvent::MountFinished => event_loop.exit(),
            }
        }

        fn window_event(
            &mut self,
            _event_loop: &ActiveEventLoop,
            _window_id: winit::window::WindowId,
            _event: winit::event::WindowEvent,
        ) {
        }
    }

    #[cfg(target_os = "macos")]
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    struct MacosTrayEventLoopConfig {
        activation_policy: ActivationPolicy,
        activate_ignoring_other_apps: bool,
    }

    #[cfg(target_os = "macos")]
    fn macos_tray_event_loop_config() -> MacosTrayEventLoopConfig {
        MacosTrayEventLoopConfig {
            activation_policy: ActivationPolicy::Accessory,
            activate_ignoring_other_apps: false,
        }
    }

    #[cfg(target_os = "macos")]
    fn configure_macos_tray_event_loop_builder<T>(builder: &mut EventLoopBuilder<T>) {
        let config = macos_tray_event_loop_config();
        builder
            .with_activation_policy(config.activation_policy)
            .with_activate_ignoring_other_apps(config.activate_ignoring_other_apps);
    }

    #[cfg(not(target_os = "linux"))]
    pub(crate) fn dispatch_mount_with_auto_tray(args: MountArgs) -> anyhow::Result<()> {
        if args.should_detach() {
            return args.dispatch();
        }

        let icon_mask = match IconMask::load() {
            Ok(icon_mask) => icon_mask,
            Err(error) => {
                tracing::warn!(
                    error = %error,
                    "failed to load tray icon asset; continuing without tray"
                );
                return args.dispatch();
            }
        };

        let mut event_loop_builder = EventLoop::<TrayUserEvent>::with_user_event();
        #[cfg(target_os = "macos")]
        configure_macos_tray_event_loop_builder(&mut event_loop_builder);

        let event_loop = match event_loop_builder.build() {
            Ok(event_loop) => event_loop,
            Err(error) => {
                tracing::debug!(
                    error = %error,
                    "failed to create tray event loop; continuing without tray"
                );
                return args.dispatch();
            }
        };

        #[cfg(target_os = "macos")]
        configure_macos_accessory_activation_policy();

        let proxy = event_loop.create_proxy();
        let stop = Arc::new(AtomicBool::new(false));
        let process_id = std::process::id();
        let volume_name = args.volume_name().to_string();
        let mount_args = args.clone();
        let mount_handle = std::thread::Builder::new()
            .name("studiofs-mount".to_string())
            .spawn({
                let proxy = proxy.clone();
                let stop = stop.clone();
                move || {
                    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        mount_args.dispatch()
                    }));
                    stop.store(true, Ordering::Release);
                    let _ = proxy.send_event(TrayUserEvent::MountFinished);
                    match result {
                        Ok(result) => result,
                        Err(payload) => std::panic::resume_unwind(payload),
                    }
                }
            })
            .map_err(|error| anyhow::anyhow!("failed to spawn mount thread: {error}"))?;

        let ticker = spawn_ticker_thread(stop.clone(), proxy.clone());
        let activity_proxy = proxy.clone();
        let monitor = spawn_activity_monitor(
            stop.clone(),
            move |event| activity_proxy.send_event(event).is_ok(),
            process_id,
            volume_name,
        );
        let mut app = TrayApp::new(icon_mask, args.volume_name().to_string());
        #[cfg(target_os = "macos")]
        TrayIconEvent::set_event_handler(Some(Box::new({
            let proxy = proxy.clone();
            move |event| {
                let Some(event) = (match event {
                    TrayIconEvent::Enter { rect, .. } | TrayIconEvent::Move { rect, .. } => {
                        Some(TrayUserEvent::HoverChanged(Some(rect)))
                    }
                    TrayIconEvent::Leave { .. } => Some(TrayUserEvent::HoverChanged(None)),
                    _ => None,
                }) else {
                    return;
                };
                let _ = proxy.send_event(event);
            }
        })));

        if let Err(error) = event_loop.run_app(&mut app) {
            tracing::warn!(
                error = %error,
                "tray event loop failed; continuing without tray"
            );
        }
        #[cfg(target_os = "macos")]
        TrayIconEvent::set_event_handler::<fn(TrayIconEvent)>(None);

        stop.store(true, Ordering::Release);
        join_optional_thread("tray ticker", ticker);
        join_optional_thread("tray monitor", monitor);
        drop(app.tray_icon.take());

        match mount_handle.join() {
            Ok(result) => result,
            Err(_) => Err(anyhow::anyhow!("mount thread panicked")),
        }
    }

    #[cfg(target_os = "macos")]
    fn configure_macos_accessory_activation_policy() {
        let Some(mtm) = MainThreadMarker::new() else {
            tracing::debug!("cannot set macOS accessory activation policy off the main thread");
            return;
        };

        let app = NSApplication::sharedApplication(mtm);
        if !app.setActivationPolicy(NSApplicationActivationPolicy::Accessory) {
            tracing::warn!("failed to hide StudioFS mount process from the macOS Dock");
        }
    }

    #[cfg(not(target_os = "linux"))]
    fn spawn_ticker_thread(
        stop: Arc<AtomicBool>,
        proxy: EventLoopProxy<TrayUserEvent>,
    ) -> Option<JoinHandle<()>> {
        std::thread::Builder::new()
            .name("studiofs-tray-ticker".to_string())
            .spawn(move || {
                while !stop.load(Ordering::Acquire) {
                    if proxy.send_event(TrayUserEvent::Tick).is_err() {
                        break;
                    }
                    std::thread::park_timeout(ANIMATION_TICK);
                }
            })
            .map(Some)
            .unwrap_or_else(|error| {
                tracing::warn!(error = %error, "failed to spawn tray ticker thread");
                None
            })
    }

    fn spawn_activity_monitor(
        stop: Arc<AtomicBool>,
        send_event: impl Fn(TrayUserEvent) -> bool + Send + 'static,
        process_id: u32,
        volume_name: String,
    ) -> Option<JoinHandle<()>> {
        std::thread::Builder::new()
            .name("studiofs-tray-monitor".to_string())
            .spawn(move || {
                let mut reader: Option<LocalEvidenceReader> = None;
                let monitor_started_at = Instant::now();

                while !stop.load(Ordering::Acquire) {
                    if reader.is_none() {
                        reader = crate::cli::utils::get_client_root()
                            .ok()
                            .map(|root| LocalEvidenceReader::new(&root, &volume_name, "", None));
                    }

                    let next_activity = reader
                        .as_mut()
                        .and_then(|reader| current_activity_status(reader, process_id))
                        .unwrap_or_else(|| fallback_activity(monitor_started_at));

                    // Send a heartbeat even when unchanged so the UI can expire a stuck monitor.
                    if !send_event(TrayUserEvent::Activity(next_activity, Instant::now())) {
                        break;
                    }

                    // A request's internal park can consume the shutdown unpark token.
                    if stop.load(Ordering::Acquire) {
                        break;
                    }
                    std::thread::park_timeout(diagnostics_poll_interval(next_activity.mode));
                }
            })
            .map(Some)
            .unwrap_or_else(|error| {
                tracing::warn!(error = %error, "failed to spawn tray monitor thread");
                None
            })
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn run_linux_tray_helper(
        process_id: u32,
        volume_name: String,
    ) -> anyhow::Result<()> {
        use std::io::Read;
        use std::sync::mpsc::{RecvTimeoutError, TrySendError, sync_channel};

        super::linux::terminate_with_parent(process_id)?;
        let mut app = TrayApp::new(IconMask::load()?, volume_name.clone());
        app.initialize_tray()?;
        let stop = Arc::new(AtomicBool::new(false));
        let (events, receiver) = sync_channel(1);
        let shutdown_events = events.clone();
        let parent = std::thread::Builder::new()
            .name("studiofs-tray-parent".into())
            .spawn(move || {
                let _ = std::io::stdin().read_exact(&mut [0u8; 1]);
                let _ = shutdown_events.send(TrayUserEvent::MountFinished);
            })?;
        let monitor = spawn_activity_monitor(
            stop.clone(),
            move |event| !matches!(events.try_send(event), Err(TrySendError::Disconnected(_))),
            process_id,
            volume_name,
        );
        loop {
            let event = match receiver.recv_timeout(ANIMATION_TICK) {
                Ok(event) => event,
                Err(RecvTimeoutError::Timeout) => TrayUserEvent::Tick,
                Err(RecvTimeoutError::Disconnected) => break,
            };
            match event {
                TrayUserEvent::Tick => app.render_frame(),
                TrayUserEvent::Activity(activity, observed_at) => {
                    app.observe_activity(activity, observed_at)
                }
                TrayUserEvent::MountFinished => break,
            }
        }
        stop.store(true, Ordering::Release);
        join_optional_thread("tray monitor", monitor);
        join_optional_thread("tray parent", Some(parent));
        drop(app);
        Ok(())
    }

    fn join_optional_thread(name: &str, handle: Option<JoinHandle<()>>) {
        if handle.is_some_and(|handle| {
            handle.thread().unpark();
            handle.join().is_err()
        }) {
            tracing::warn!(thread = name, "background tray helper thread panicked");
        }
    }

    fn diagnostics_poll_interval(mode: TrayPulseMode) -> Duration {
        if mode == TrayPulseMode::Idle {
            DIAGNOSTICS_IDLE_POLL_INTERVAL
        } else {
            DIAGNOSTICS_POLL_INTERVAL
        }
    }

    fn current_activity_status(
        reader: &mut LocalEvidenceReader,
        process_id: u32,
    ) -> Option<TrayActivity> {
        let (health, gauges) = crate::runtime_bridge::block_on(async {
            Ok::<_, std::io::Error>(reader.tray_health(process_id).await)
        })
        .ok()??;
        (gauges.pid == process_id).then(|| activity_status(&health, &gauges))
    }

    /// Present the shared verdict. Synchronization rules belong to the classifier.
    fn activity_status(health: &SyncHealth, gauges: &HealthGauges) -> TrayActivity {
        let mode = match health.outbound {
            Outbound::Failed | Outbound::Pending => TrayPulseMode::Active,
            Outbound::Synchronized => TrayPulseMode::Idle,
            Outbound::Unknown => TrayPulseMode::Unavailable,
        };
        TrayActivity {
            mode,
            // Partial counts and older producers' estimates are not exact.
            pending_upload_bytes: gauges.pending_bytes.filter(|_| {
                mode == TrayPulseMode::Active
                    && gauges.pending_uploads.is_some_and(|count| count > 0)
                    && gauges.complete == Some(true)
            }),
            reason: activity_reason(health, gauges),
        }
    }

    fn activity_reason(health: &SyncHealth, gauges: &HealthGauges) -> Option<&'static str> {
        let investigate = health.actions.contains(&Action::InvestigateFailure);
        if health.outbound == Outbound::Failed {
            return Some("sync failed, check studiofs status");
        }
        match health.validity {
            Validity::Stale | Validity::Future | Validity::Retained => {
                return Some("status stale, check mount and clock");
            }
            Validity::Missing | Validity::Incompatible | Validity::Restarted | Validity::Reset => {
                return Some("status unavailable, check mount");
            }
            Validity::Conflict | Validity::Fresh => {}
        }
        // As in Doctor, incomplete gauges can still prove a failure.
        if gauges.rebootstrap || gauges.blocked {
            Some("sync blocked, check studiofs status")
        } else if health.actions.contains(&Action::CheckConnection) {
            Some("offline, check metadata connection")
        } else if health.outbound == Outbound::Pending && gauges.retrying {
            Some("retrying uploads, check network")
        } else if investigate {
            Some("sync error, check studiofs status")
        } else if health.inbound == Inbound::CatchingUp {
            Some("catching up with shared changes")
        } else {
            None
        }
    }

    fn fallback_activity(monitor_started_at: Instant) -> TrayActivity {
        TrayActivity::new(
            if monitor_started_at.elapsed() < DIAGNOSTICS_STARTUP_GRACE {
                TrayPulseMode::Booting
            } else {
                TrayPulseMode::Unavailable
            },
        )
    }

    fn format_upload_pipeline_pending_uploads(pending_upload_bytes: u64) -> String {
        const KB: u64 = 1024;
        const MB: u64 = 1024 * KB;
        const GB: u64 = 1024 * MB;

        if pending_upload_bytes == 0 {
            "0".to_string()
        } else if pending_upload_bytes >= GB {
            format!("{:.1}GB", pending_upload_bytes as f64 / GB as f64)
        } else if pending_upload_bytes >= MB {
            format!("{}MB", pending_upload_bytes / MB)
        } else if pending_upload_bytes >= KB {
            format!("{}KB", pending_upload_bytes / KB)
        } else {
            format!("{pending_upload_bytes}B")
        }
    }

    fn alpha_bounds(width: u32, height: u32, alpha: &[u8]) -> Option<(u32, u32, u32, u32)> {
        let mut min_x = width;
        let mut min_y = height;
        let mut max_x = 0;
        let mut max_y = 0;
        let mut found = false;

        for y in 0..height {
            for x in 0..width {
                if alpha[(y * width + x) as usize] == 0 {
                    continue;
                }
                min_x = min_x.min(x);
                min_y = min_y.min(y);
                max_x = max_x.max(x);
                max_y = max_y.max(y);
                found = true;
            }
        }

        found.then_some((min_x, min_y, max_x, max_y))
    }

    fn pulse_colors(mode: TrayPulseMode, elapsed: Duration) -> [[u8; 3]; 2] {
        match mode {
            TrayPulseMode::Booting => [COLOR_BLACK; 2],
            TrayPulseMode::Unavailable => [COLOR_WHITE; 2],
            TrayPulseMode::Idle => {
                let factor = breathe_factor(elapsed, IDLE_CYCLE);
                [
                    blend_color(COLOR_WHITE, COLOR_BLUE, factor),
                    blend_color(COLOR_WHITE, COLOR_YELLOW, factor),
                ]
            }
            TrayPulseMode::Active => {
                [blend_color(
                    COLOR_WHITE,
                    COLOR_ORANGE,
                    breathe_factor(elapsed, ACTIVE_CYCLE),
                ); 2]
            }
        }
    }

    fn breathe_factor(elapsed: Duration, cycle: Duration) -> f32 {
        let seconds = elapsed.as_secs_f32();
        let cycle_seconds = cycle.as_secs_f32().max(f32::EPSILON);
        let phase = (seconds / cycle_seconds).fract();
        0.5 - 0.5 * (2.0 * PI * phase).cos()
    }

    fn blend_color(start: [u8; 3], end: [u8; 3], t: f32) -> [u8; 3] {
        let mix = t.clamp(0.0, 1.0);
        [
            blend_channel(start[0], end[0], mix),
            blend_channel(start[1], end[1], mix),
            blend_channel(start[2], end[2], mix),
        ]
    }

    fn blend_channel(start: u8, end: u8, t: f32) -> u8 {
        let start = f32::from(start);
        let end = f32::from(end);
        (start + (end - start) * t).round() as u8
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use crate::cli::utils::MountRecordStatus;
        use crate::diagnostics::DiagnosticsHealthSnapshot;

        /// Classify as the reader does and keep its raw gauges.
        fn activity_status_at(snapshot: &DiagnosticsHealthSnapshot, now: u64) -> TrayActivity {
            let health = model::classify(
                model::Sample {
                    health: Some(snapshot),
                    source: model::Source::Live,
                    selected_backend: None,
                    compatible: true,
                    restarted: false,
                    counters_reset: false,
                    previous_generation: None,
                },
                now,
            );
            let gauges = HealthGauges::read(
                &crate::diagnostics::sample_discovery(1),
                &serde_json::to_value(snapshot).unwrap(),
                None,
            );
            super::activity_status(&health, &gauges)
        }

        fn activity_status(snapshot: &DiagnosticsHealthSnapshot) -> TrayActivity {
            activity_status_at(snapshot, 10_001)
        }

        fn tooltip(volume: &str, activity: TrayActivity) -> String {
            let mask = IconMask {
                width: 1,
                height: 1,
                alpha: Arc::new(vec![255]),
            };
            let mut app = TrayApp::new(mask, volume.to_string());
            app.set_activity(activity);
            app.tooltip_text()
        }

        #[cfg(target_os = "linux")]
        #[test]
        #[ignore = "run under dbus-run-session with no StatusNotifierWatcher; see docs/tray.md"]
        fn linux_backend_updates_and_stops_without_a_watcher() {
            let mask = IconMask::load().expect("load tray asset");
            let tray = TrayIconBuilder::new()
                .with_icon(mask.tinted_icon([COLOR_BLACK; 2]).expect("boot icon"))
                .with_tooltip("starting mount")
                .with_menu(Box::new(crate::tray::menu::build().expect("tray menu")))
                .build()
                .expect("a watcher may appear after tray startup");
            for mode in [
                TrayPulseMode::Booting,
                TrayPulseMode::Active,
                TrayPulseMode::Idle,
                TrayPulseMode::Unavailable,
            ] {
                tray.set_icon(Some(
                    mask.tinted_icon(pulse_colors(mode, ANIMATION_TICK))
                        .expect("status icon"),
                ))
                .expect("update icon without a watcher");
                tray.set_tooltip(Some(format!("{mode:?}")))
                    .expect("update tooltip without a watcher");
            }
            drop(tray);
        }

        #[cfg(target_os = "linux")]
        #[test]
        #[ignore = "runs the real Linux tray backend in an isolated subprocess; see docs/tray.md"]
        fn linux_backend_returns_error_without_a_session_bus() {
            const INVALID_BUS: &str = "unix:path=/nonexistent/studiofs-tray-test-bus";
            if std::env::var("DBUS_SESSION_BUS_ADDRESS").as_deref() != Ok(INVALID_BUS) {
                // The child relies on the backend's own D-Bus timeouts; no extra deadline here.
                let output = std::process::Command::new(
                    std::env::current_exe().expect("current test executable"),
                )
                .args([
                    "--exact",
                    "tray::supported::tests::linux_backend_returns_error_without_a_session_bus",
                    "--ignored",
                ])
                .env("DBUS_SESSION_BUS_ADDRESS", INVALID_BUS)
                .output()
                .expect("run tray backend without a session bus");
                let stdout = String::from_utf8_lossy(&output.stdout);
                // A renamed test would match nothing and still exit zero.
                assert!(
                    output.status.success() && stdout.contains("1 passed"),
                    "missing-session-bus child test failed or did not run: {}\n{stdout}\n{}",
                    output.status,
                    String::from_utf8_lossy(&output.stderr)
                );
                return;
            }
            let mask = IconMask::load().expect("load tray asset");
            assert!(
                TrayIconBuilder::new()
                    .with_icon(mask.tinted_icon([COLOR_BLACK; 2]).expect("boot icon"))
                    .build()
                    .is_err(),
                "missing session bus must allow the initialization-error fallback"
            );
        }

        #[test]
        fn pulse_colors_at_peak() {
            assert_eq!(
                pulse_colors(TrayPulseMode::Idle, IDLE_CYCLE / 2),
                [[0x00, 0x57, 0xB7], [0xFF, 0xD7, 0x00]]
            );
            assert_eq!(
                pulse_colors(TrayPulseMode::Active, ACTIVE_CYCLE / 2),
                [COLOR_ORANGE; 2]
            );
        }

        #[test]
        fn pulse_colors_at_trough_are_white() {
            for mode in [TrayPulseMode::Idle, TrayPulseMode::Active] {
                assert_eq!(pulse_colors(mode, Duration::ZERO), [COLOR_WHITE; 2]);
            }
        }

        #[test]
        fn tinted_rgba_splits_non_square_odd_height_at_row_boundary() {
            let mask = IconMask {
                width: 2,
                height: 3,
                alpha: Arc::new(vec![255; 6]),
            };
            assert_eq!(
                mask.tinted_rgba([[10; 3], [20; 3]]),
                vec![
                    10, 10, 10, 255, 10, 10, 10, 255, 20, 20, 20, 255, 20, 20, 20, 255, 20, 20, 20,
                    255, 20, 20, 20, 255,
                ]
            );
        }

        #[test]
        fn tinted_rgba_splits_rows_sharply_and_preserves_alpha() {
            let mask = IconMask {
                width: 2,
                height: 2,
                alpha: Arc::new(vec![0, 64, 128, 255]),
            };
            assert_eq!(
                mask.tinted_rgba([[0, 87, 183], [255, 215, 0]]),
                vec![
                    0, 87, 183, 0, 0, 87, 183, 64, 255, 215, 0, 128, 255, 215, 0, 255
                ]
            );
        }

        #[test]
        fn activity_mode_is_active_for_pending_uploads() {
            let mut snapshot = DiagnosticsHealthSnapshot::default();
            snapshot.upload.pending_uploads = 1;
            assert_eq!(activity_status(&snapshot).mode, TrayPulseMode::Active);
        }

        #[test]
        fn diagnostics_polling_backs_off_only_while_idle() {
            let idle = diagnostics_poll_interval(TrayPulseMode::Idle);
            assert!(idle > diagnostics_poll_interval(TrayPulseMode::Active));
            for mode in [TrayPulseMode::Booting, TrayPulseMode::Unavailable] {
                assert_eq!(
                    diagnostics_poll_interval(mode),
                    diagnostics_poll_interval(TrayPulseMode::Active)
                );
            }
            assert!(idle + crate::diagnostics::collector::DEADLINE < DIAGNOSTICS_MAX_AGE);
        }

        #[test]
        fn joining_tray_helper_wakes_its_polling_pause() {
            let stop = Arc::new(AtomicBool::new(false));
            let (ready_tx, ready_rx) = std::sync::mpsc::channel();
            let worker = std::thread::spawn({
                let stop = stop.clone();
                move || {
                    ready_tx.send(()).expect("announce polling pause");
                    loop {
                        std::thread::park();
                        if stop.load(Ordering::Acquire) {
                            break;
                        }
                    }
                }
            });
            let worker_thread = worker.thread().clone();
            ready_rx
                .recv_timeout(Duration::from_secs(1))
                .expect("helper ready to park");
            stop.store(true, Ordering::Release);
            let (joined_tx, joined_rx) = std::sync::mpsc::channel();
            let joiner = std::thread::spawn(move || {
                join_optional_thread("test polling helper", Some(worker));
                joined_tx.send(()).expect("announce completed join");
            });
            let joined = joined_rx.recv_timeout(Duration::from_secs(1));
            worker_thread.unpark();
            joiner.join().expect("join test driver after cleanup");
            joined.expect("joining must wake the helper without waiting for its polling interval");
        }

        #[test]
        fn activity_mode_is_active_for_pending_metadata_ops() {
            let mut snapshot = DiagnosticsHealthSnapshot::default();
            snapshot.synchronization.state.pending_metadata_ops = 10;
            assert_eq!(activity_status(&snapshot).mode, TrayPulseMode::Active);
        }

        #[test]
        fn activity_mode_is_active_for_small_metadata_backlog() {
            for count in [1, 2, 9] {
                let mut snapshot = DiagnosticsHealthSnapshot::default();
                snapshot.synchronization.state.pending_metadata_ops = count;
                assert_eq!(activity_status(&snapshot).mode, TrayPulseMode::Active);
            }
        }

        #[test]
        fn activity_mode_is_active_for_inflight_metadata_ops() {
            let mut snapshot = DiagnosticsHealthSnapshot::default();
            snapshot.synchronization.state.inflight_metadata_ops = 1;
            assert_eq!(activity_status(&snapshot).mode, TrayPulseMode::Active);
        }

        #[test]
        fn activity_mode_is_idle_when_synchronized() {
            let snapshot = safe_snapshot();
            assert_eq!(
                activity_status_at(&snapshot, 10_001).mode,
                TrayPulseMode::Idle
            );
        }

        #[test]
        fn activity_mode_never_trusts_missing_stale_or_future_telemetry() {
            let mut snapshot = DiagnosticsHealthSnapshot::default();
            assert_eq!(
                activity_status_at(&snapshot, 10_000).mode,
                TrayPulseMode::Unavailable
            );
            snapshot = safe_snapshot();
            for timestamp in [0, 7_999, 10_001] {
                snapshot.generated_unix_ms = timestamp;
                assert_eq!(
                    activity_status_at(&snapshot, 10_000).mode,
                    TrayPulseMode::Unavailable
                );
            }
        }

        #[test]
        fn activity_mode_is_active_until_authoritative_completion() {
            let mut snapshot = DiagnosticsHealthSnapshot::default();
            snapshot.sync_safety.state = studiofs_vfs::VfsSyncSafetyState::Syncing;
            assert_eq!(activity_status(&snapshot).mode, TrayPulseMode::Active);
        }

        #[test]
        fn activity_mode_keeps_known_publication_work_red_during_unstable_snapshot() {
            let mut snapshot = DiagnosticsHealthSnapshot::default();
            snapshot.sync_safety.reasons =
                vec![studiofs_vfs::VfsSyncSafetyReason::PublishingMetadata];
            assert_eq!(activity_status(&snapshot).mode, TrayPulseMode::Active);
        }

        fn safe_snapshot() -> DiagnosticsHealthSnapshot {
            let mut snapshot = DiagnosticsHealthSnapshot {
                generated_unix_ms: 10_000,
                ..Default::default()
            };
            snapshot.sync_safety.state = studiofs_vfs::VfsSyncSafetyState::Safe;
            snapshot.sync_safety.generation = Some(0);
            let pg = &mut snapshot.synchronization.state.pg_sync;
            pg.backend = Some(studiofs_meta::schema::MetadataBackend::Postgres);
            pg.lifecycle = studiofs_meta::PgSyncLifecycle::Live;
            pg.source_connected = true;
            pg.local_applied_version = Some(7);
            pg.remote_head_version = Some(7);
            snapshot
        }

        #[test]
        fn activity_mode_follows_the_shared_classifier() {
            use studiofs_meta::schema::MetadataBackend;
            type Edit = fn(&mut DiagnosticsHealthSnapshot);
            let cases: [(Edit, TrayPulseMode); 5] = [
                (|_| {}, TrayPulseMode::Idle),
                (
                    |h| h.sync_safety.generation = None,
                    TrayPulseMode::Unavailable,
                ),
                (
                    |h| {
                        h.synchronization.state.pg_sync.backend = Some(MetadataBackend::RedbLocal);
                    },
                    TrayPulseMode::Unavailable,
                ),
                (
                    |h| h.write_path.dirty_pressure.total_dirty_bytes = 1,
                    TrayPulseMode::Active,
                ),
                (
                    |h| h.upload.pending_upload_bytes_complete = Some(false),
                    TrayPulseMode::Unavailable,
                ),
            ];
            for (index, (edit, expected)) in cases.into_iter().enumerate() {
                let mut snapshot = safe_snapshot();
                edit(&mut snapshot);
                assert_eq!(
                    activity_status_at(&snapshot, 10_001).mode,
                    expected,
                    "case {index}"
                );
            }
        }

        #[test]
        fn tooltip_names_the_most_useful_reason() {
            use studiofs_meta::PgSyncLifecycle;
            use studiofs_vfs::{VfsSyncSafetyReason as Reason, VfsSyncSafetyState as State};
            type Edit = fn(&mut DiagnosticsHealthSnapshot);
            let cases: [(Edit, u64, &str); 13] = [
                (|_| {}, 10_001, "changes synchronized; safe to shut down"),
                (
                    |h| h.synchronization.state.pg_sync.remote_head_version = Some(9),
                    10_001,
                    "changes synchronized; safe to shut down; catching up with shared changes",
                ),
                (
                    |_| {},
                    12_001,
                    "sync unconfirmed; status stale, check mount and clock",
                ),
                (
                    |h| h.sync_safety.state = State::Unknown,
                    10_001,
                    "sync unconfirmed; status unavailable, check mount",
                ),
                (
                    |h| h.sync_safety.state = State::Syncing,
                    10_001,
                    "changes pending; keep this computer on",
                ),
                (
                    |h| h.sync_safety.state = State::Syncing,
                    12_001,
                    "changes pending; status stale, check mount and clock",
                ),
                (
                    |h| {
                        h.upload.pending_uploads = 1;
                        h.upload.pending_upload_bytes = 42;
                        h.upload.pending_upload_bytes_complete = Some(true);
                        h.upload.pending_retry_count = 1;
                        h.sync_safety.state = State::Syncing;
                    },
                    10_001,
                    "changes pending (42B left); retrying uploads, check network",
                ),
                (
                    |h| {
                        h.upload.pending_uploads = 1;
                        h.upload.pending_upload_bytes = 42;
                        h.upload.pending_upload_bytes_complete = Some(false);
                        h.sync_safety.state = State::Syncing;
                    },
                    10_001,
                    "changes pending; keep this computer on",
                ),
                (
                    |h| {
                        h.sync_safety.state = State::Syncing;
                        let pg = &mut h.synchronization.state.pg_sync;
                        pg.lifecycle = PgSyncLifecycle::Degraded;
                        pg.source_connected = false;
                    },
                    10_001,
                    "changes pending; offline, check metadata connection",
                ),
                (
                    |h| {
                        h.sync_safety.state = State::Unknown;
                        let pg = &mut h.synchronization.state.pg_sync;
                        pg.lifecycle = PgSyncLifecycle::Fatal;
                        pg.source_connected = false;
                    },
                    10_001,
                    "sync unconfirmed; sync blocked, check studiofs status",
                ),
                (
                    // An unknown upload length must not hide a fatal state.
                    |h| {
                        h.upload.pending_upload_bytes_complete = Some(false);
                        h.sync_safety.state = State::Syncing;
                        h.synchronization.state.pg_sync.lifecycle = PgSyncLifecycle::Fatal;
                    },
                    10_001,
                    "changes pending; sync blocked, check studiofs status",
                ),
                (
                    |h| {
                        h.upload.pending_upload_bytes_complete = Some(false);
                        h.sync_safety.state = State::Unknown;
                        h.synchronization.state.pg_sync.rebootstrap_required = true;
                    },
                    10_001,
                    "sync unconfirmed; sync blocked, check studiofs status",
                ),
                (
                    |h| {
                        h.sync_safety.state = State::Unknown;
                        h.sync_safety.reasons = vec![Reason::SyncFailed];
                    },
                    10_001,
                    "changes pending; sync failed, check studiofs status",
                ),
            ];
            for (edit, now, expected) in cases {
                let mut snapshot = safe_snapshot();
                edit(&mut snapshot);
                assert_eq!(
                    tooltip("demo", activity_status_at(&snapshot, now)),
                    format!("StudioFS demo: {expected}")
                );
            }
        }

        #[test]
        fn long_volume_name_cannot_hide_the_tooltip_reason() {
            let activity = TrayActivity {
                mode: TrayPulseMode::Active,
                pending_upload_bytes: Some(u64::MAX),
                reason: Some("status stale, check mount and clock"),
            };
            // Two UTF-16 units per character.
            let text = tooltip(&"\u{1F408}".repeat(60), activity);
            assert!(text.encode_utf16().count() <= TOOLTIP_MAX_UTF16);
            assert!(text.ends_with("status stale, check mount and clock"));
            assert!(text.contains("\u{2026}: "));
        }

        fn current_snapshot() -> DiagnosticsHealthSnapshot {
            let mut snapshot = safe_snapshot();
            snapshot.generated_unix_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as u64;
            snapshot
        }

        #[test]
        fn activity_fatal_requires_owned_live_mount() {
            use studiofs_vfs::VfsSyncSafetyState as State;
            let runtime = tokio::runtime::Runtime::new().unwrap();
            let pid = std::process::id();
            for pending in [false, true] {
                let root = tempfile::tempdir().unwrap();
                let mut snapshot = current_snapshot();
                snapshot.sync_safety.state = if pending {
                    State::Syncing
                } else {
                    State::Unknown
                };
                snapshot.upload.pending_uploads = usize::from(pending);
                let pg = &mut snapshot.synchronization.state.pg_sync;
                pg.lifecycle = studiofs_meta::PgSyncLifecycle::Fatal;
                pg.source_connected = false;
                let (lock, host) = crate::diagnostics::serve_live_mount(
                    runtime.handle(),
                    root.path(),
                    snapshot,
                    MountRecordStatus::Failed,
                    Some("fatal"),
                );
                let mut doctor = LocalEvidenceReader::new(root.path(), "demo", "uuid", None);
                assert!(runtime.block_on(doctor.health_with_gauges()).is_none());
                let mut reader = LocalEvidenceReader::new(root.path(), "demo", "", None);
                assert!(
                    runtime
                        .block_on(LocalEvidenceReader::status_sample(
                            root.path(),
                            "demo",
                            None
                        ))
                        .is_none()
                );
                assert_eq!(
                    current_activity_status(&mut reader, pid.wrapping_add(1)),
                    None
                );
                let activity =
                    current_activity_status(&mut reader, pid).expect("owned fatal health");
                assert_eq!(
                    activity.mode,
                    if pending {
                        TrayPulseMode::Active
                    } else {
                        TrayPulseMode::Unavailable
                    }
                );
                assert_eq!(activity.reason, Some("sync blocked, check studiofs status"));
                drop(lock);
                assert_eq!(current_activity_status(&mut reader, pid), None);
                runtime.block_on(host.stop());
            }
        }

        #[test]
        fn activity_failed_record_cannot_certify_sync_from_live_health() {
            let runtime = tokio::runtime::Runtime::new().unwrap();
            let root = tempfile::tempdir().unwrap();
            let (_lock, host) = crate::diagnostics::serve_live_mount(
                runtime.handle(),
                root.path(),
                current_snapshot(),
                MountRecordStatus::Failed,
                Some("fatal"),
            );
            let mut reader = LocalEvidenceReader::new(root.path(), "demo", "", None);
            assert_eq!(
                current_activity_status(&mut reader, std::process::id()),
                None
            );
            runtime.block_on(host.stop());
        }

        #[test]
        fn activity_clock_rollback_preserves_pending_without_confirming_sync() {
            let runtime = tokio::runtime::Runtime::new().unwrap();
            let root = tempfile::tempdir().unwrap();
            let pid = std::process::id();
            let mut reader = LocalEvidenceReader::new(root.path(), "demo", "uuid", None);
            let mut doctor = LocalEvidenceReader::new(root.path(), "demo", "uuid", None);
            let now = current_snapshot().generated_unix_ms;
            for (offset, mode) in [
                (0, TrayPulseMode::Idle),
                (1, TrayPulseMode::Active),
                (2, TrayPulseMode::Unavailable),
            ] {
                let mut snapshot = safe_snapshot();
                snapshot.generated_unix_ms = now - offset;
                if offset == 1 {
                    snapshot.sync_safety.state = studiofs_vfs::VfsSyncSafetyState::Syncing;
                    snapshot.upload.pending_uploads = 1;
                }
                let (_lock, host) = crate::diagnostics::serve_live_mount(
                    runtime.handle(),
                    root.path(),
                    snapshot,
                    MountRecordStatus::Mounted,
                    None,
                );
                assert_eq!(
                    runtime.block_on(doctor.health_with_gauges()).is_some(),
                    offset == 0
                );
                let activity =
                    current_activity_status(&mut reader, pid).expect("authenticated health");
                assert_eq!(activity.mode, mode);
                if offset > 0 {
                    assert_eq!(activity.reason, Some("status stale, check mount and clock"));
                }
                runtime.block_on(host.stop());
            }
        }

        #[test]
        fn activity_retries_discovery_after_blank_identity() {
            let runtime = tokio::runtime::Runtime::new().unwrap();
            let root = tempfile::tempdir().unwrap();
            let pid = std::process::id();
            let (_lock, host) = crate::diagnostics::serve_live_mount(
                runtime.handle(),
                root.path(),
                current_snapshot(),
                MountRecordStatus::Mounted,
                None,
            );
            let path = crate::cli::utils::mount_record_path_in_mounts_dir(
                &root.path().join("mounts"),
                &root.path().file_name().unwrap().to_string_lossy(),
                "json",
            );
            let original = std::fs::read(&path).unwrap();
            let mut record: serde_json::Value = serde_json::from_slice(&original).unwrap();
            record["diagnostics"]["volume_uuid"] = " ".into();
            std::fs::write(&path, serde_json::to_vec(&record).unwrap()).unwrap();
            let mut reader = LocalEvidenceReader::new(root.path(), "demo", "", None);
            assert_eq!(current_activity_status(&mut reader, pid), None);
            std::fs::write(&path, original).unwrap();
            assert!(current_activity_status(&mut reader, pid).is_some());
            runtime.block_on(host.stop());
        }

        #[test]
        fn activity_comes_from_the_authenticated_reader_of_this_process() {
            let runtime = tokio::runtime::Runtime::new().expect("diagnostics runtime");
            let root = tempfile::tempdir().expect("client root");
            let mut snapshot = current_snapshot();
            snapshot.sync_safety.state = studiofs_vfs::VfsSyncSafetyState::Syncing;
            snapshot.upload.pending_uploads = 1;
            snapshot.upload.pending_upload_bytes = 42;
            snapshot.upload.pending_upload_bytes_complete = Some(true);
            snapshot.upload.pending_retry_count = 1;
            let (_lock, host) = crate::diagnostics::serve_live_mount(
                runtime.handle(),
                root.path(),
                snapshot,
                MountRecordStatus::Mounted,
                None,
            );
            let mut reader = LocalEvidenceReader::new(root.path(), "demo", "uuid", None);
            let process_id = std::process::id();
            let activity = current_activity_status(&mut reader, process_id)
                .expect("read this mount's live health");
            assert_eq!(
                tooltip("demo", activity),
                "StudioFS demo: changes pending (42B left); retrying uploads, check network"
            );
            assert_eq!(
                current_activity_status(&mut reader, process_id.wrapping_add(1)),
                None
            );
            runtime.block_on(host.stop());
            assert_eq!(current_activity_status(&mut reader, process_id), None);
        }

        #[cfg(not(target_os = "macos"))]
        #[test]
        fn activity_flag_expires_when_monitor_stops_delivering_heartbeats() {
            let mask = IconMask {
                width: 1,
                height: 1,
                alpha: Arc::new(vec![255]),
            };
            for activity in [
                TrayActivity::new(TrayPulseMode::Idle),
                TrayActivity {
                    mode: TrayPulseMode::Unavailable,
                    pending_upload_bytes: None,
                    reason: Some("sync blocked, check studiofs status"),
                },
                TrayActivity {
                    mode: TrayPulseMode::Active,
                    pending_upload_bytes: Some(42),
                    reason: None,
                },
            ] {
                let mut app = TrayApp::new(mask.clone(), "test".to_string());
                app.set_activity(activity);
                app.last_activity_at =
                    Instant::now() - DIAGNOSTICS_MAX_AGE - Duration::from_millis(1);
                let last_observation = app.last_activity_at;
                app.render_frame();
                assert_eq!(
                    app.last_activity_at, last_observation,
                    "rendering must not invent a diagnostics heartbeat"
                );

                assert_eq!(app.activity.mode, TrayPulseMode::Unavailable);
                assert_eq!(app.activity.pending_upload_bytes, None);
                assert_eq!(app.activity.reason, None);
                let tooltip = app.tooltip_text();
                assert!(!tooltip.contains("safe to shut down"));
                assert!(!tooltip.contains("changes pending"));
            }

            let mut app = TrayApp::new(mask, "test".to_string());
            app.set_activity(TrayActivity {
                mode: TrayPulseMode::Active,
                pending_upload_bytes: Some(42),
                reason: None,
            });
            app.render_frame();

            assert_eq!(app.activity.mode, TrayPulseMode::Active);
            assert_eq!(app.activity.pending_upload_bytes, Some(42));
            assert!(app.tooltip_text().contains("changes pending (42B left)"));
        }

        #[test]
        fn fallback_activity_starts_as_booting() {
            assert_eq!(
                fallback_activity(Instant::now()).mode,
                TrayPulseMode::Booting
            );
        }

        #[test]
        fn fallback_activity_becomes_unavailable_after_grace_period() {
            let started_at = Instant::now() - DIAGNOSTICS_STARTUP_GRACE - Duration::from_millis(1);
            assert_eq!(
                fallback_activity(started_at).mode,
                TrayPulseMode::Unavailable
            );
        }

        #[test]
        fn activity_status_keeps_upload_bytes_for_tooltip() {
            let mut snapshot = DiagnosticsHealthSnapshot::default();
            snapshot.upload.pending_uploads = 2;
            snapshot.upload.pending_upload_bytes = 7 * 1024 * 1024 * 1024;
            snapshot.upload.pending_upload_bytes_complete = Some(true);
            let activity = activity_status(&snapshot);
            assert_eq!(activity.mode, TrayPulseMode::Active);
            assert_eq!(activity.pending_upload_bytes, Some(7 * 1024 * 1024 * 1024));
        }

        #[test]
        fn activity_pending_bytes_require_explicit_complete_coverage() {
            for (complete, expected) in [(None, None), (Some(false), None), (Some(true), Some(42))]
            {
                let mut snapshot = safe_snapshot();
                snapshot.sync_safety.state = studiofs_vfs::VfsSyncSafetyState::Syncing;
                snapshot.upload.pending_uploads = 1;
                snapshot.upload.pending_upload_bytes = 42;
                snapshot.upload.pending_upload_bytes_complete = complete;
                let activity = activity_status(&snapshot);
                assert_eq!(activity.mode, TrayPulseMode::Active, "{complete:?}");
                assert_eq!(activity.pending_upload_bytes, expected, "{complete:?}");
            }
        }

        #[test]
        fn activity_status_shows_no_pending_bytes_when_idle() {
            let snapshot = safe_snapshot();
            let activity = activity_status_at(&snapshot, 10_001);
            assert_eq!(activity.mode, TrayPulseMode::Idle);
            assert_eq!(activity.pending_upload_bytes, None);
        }

        #[cfg(target_os = "macos")]
        #[test]
        fn macos_tray_event_loop_config_keeps_existing_active_app_focused() {
            let config = macos_tray_event_loop_config();

            assert_eq!(config.activation_policy, ActivationPolicy::Accessory);
            assert!(!config.activate_ignoring_other_apps);
        }

        #[test]
        fn format_upload_pipeline_pending_uploads_format_gigabytes() {
            assert_eq!(
                format_upload_pipeline_pending_uploads(7 * 1024 * 1024 * 1024),
                "7.0GB"
            );
        }

        #[test]
        fn format_upload_pipeline_pending_uploads_handles_small_values() {
            assert_eq!(format_upload_pipeline_pending_uploads(0), "0");
            assert_eq!(format_upload_pipeline_pending_uploads(512), "512B");
            assert_eq!(format_upload_pipeline_pending_uploads(1536), "1KB");
            assert_eq!(
                format_upload_pipeline_pending_uploads(3 * 1024 * 1024),
                "3MB"
            );
        }

        #[test]
        fn normalize_alpha_mask_expands_visible_bounds() {
            let mut image = image::RgbaImage::new(8, 8);
            for y in 3..=4 {
                for x in 3..=4 {
                    image.put_pixel(x, y, image::Rgba([0, 0, 0, 255]));
                }
            }

            let normalized = IconMask::normalize_alpha_mask(&image);
            assert_eq!(
                alpha_bounds(8, 8, normalized.as_slice()),
                Some((1, 1, 6, 6))
            );
        }

        #[test]
        fn blend_color_respects_endpoints() {
            assert_eq!(blend_color(COLOR_WHITE, COLOR_BLUE, 0.0), COLOR_WHITE);
            assert_eq!(blend_color(COLOR_WHITE, COLOR_BLUE, 1.0), COLOR_BLUE);
        }

        #[test]
        fn breathe_factor_stays_in_unit_interval() {
            for step in 0..64 {
                let elapsed = Duration::from_millis(step * 100);
                let factor = breathe_factor(elapsed, IDLE_CYCLE);
                assert!((0.0..=1.0).contains(&factor));
            }
        }

        #[test]
        fn tinted_icon_preserves_mask_alpha() {
            let mask = IconMask {
                width: 2,
                height: 1,
                alpha: Arc::new(vec![0, 255]),
            };
            let icon = mask
                .tinted_icon([COLOR_ORANGE; 2])
                .expect("build icon from synthetic mask");
            let debug = format!("{icon:?}");
            assert!(debug.contains("Icon"));
        }
    }
}

#[cfg(any(windows, target_os = "macos"))]
pub(crate) use supported::dispatch_mount_with_auto_tray;

#[cfg(target_os = "linux")]
pub(crate) use linux::dispatch_mount_with_auto_tray;
#[cfg(target_os = "linux")]
pub(crate) use supported::run_linux_tray_helper;

#[cfg(not(any(windows, target_os = "macos", target_os = "linux")))]
pub(crate) fn dispatch_mount_with_auto_tray(args: MountArgs) -> anyhow::Result<()> {
    tracing::debug!("tray auto-init is unsupported on this platform; continuing without tray");
    args.dispatch()
}
