use catchyall_core::i18n::t;
use ksni::menu::{MenuItem, StandardItem};
use tokio::sync::mpsc::UnboundedSender;

#[derive(Debug, Clone)]
pub enum TrayCommand {
    ToggleWindow,
    ToggleClipboard,
    PauseAll,
    ResumeAll,
    Quit,
}

pub struct CatchyAllTray {
    tx: UnboundedSender<TrayCommand>,
    pub clipboard_watch: bool,
    pub window_open: bool,
    pub tooltip_desc: String,
}

/// Generates a crisp 32x32 ARGB32 icon pixmap for KDE Plasma StatusNotifierItem.
fn make_tray_pixmap() -> Vec<ksni::Icon> {
    let size = 32i32;
    let mut data = vec![0u8; (size * size * 4) as usize];

    for y in 0..size {
        for x in 0..size {
            let idx = ((y * size + x) * 4) as usize;
            let dx = (x - 15).abs().max(0);
            let dy = (y - 15).abs().max(0);
            let in_box = !(dx > 12 && dy > 12 && (dx - 12) * (dx - 12) + (dy - 12) * (dy - 12) > 9);
            if !in_box {
                continue;
            }

            let t = (x + y) as f32 / 62.0;
            let r = 0u8;
            let g = (210.0 * (1.0 - t) + 119.0 * t) as u8;
            let b = (160.0 * (1.0 - t) + 204.0 * t) as u8;

            let is_shaft = (14..=17).contains(&x) && (6..=19).contains(&y);
            let is_head = (14..=21).contains(&y) && (x - 15).abs() <= (21 - y);
            let is_bar = (8..=23).contains(&x) && (24..=26).contains(&y);

            if is_shaft || is_head || is_bar {
                data[idx] = 255;
                data[idx + 1] = 255;
                data[idx + 2] = 255;
                data[idx + 3] = 255;
            } else {
                data[idx] = 255;
                data[idx + 1] = r;
                data[idx + 2] = g;
                data[idx + 3] = b;
            }
        }
    }

    vec![ksni::Icon {
        width: size,
        height: size,
        data,
    }]
}

impl ksni::Tray for CatchyAllTray {
    fn id(&self) -> String {
        "org.catchyall.CatchyAll".into()
    }

    fn title(&self) -> String {
        "CatchyAll".into()
    }

    fn icon_name(&self) -> String {
        String::new()
    }

    fn icon_pixmap(&self) -> Vec<ksni::Icon> {
        make_tray_pixmap()
    }

    fn tool_tip(&self) -> ksni::ToolTip {
        ksni::ToolTip {
            title: "CatchyAll".into(),
            description: self.tooltip_desc.clone(),
            icon_name: String::new(),
            icon_pixmap: Vec::new(),
        }
    }

    fn activate(&mut self, _x: i32, _y: i32) {
        let _ = self.tx.send(TrayCommand::ToggleWindow);
    }

    fn menu(&self) -> Vec<MenuItem<Self>> {
        let show_hide_label = if self.window_open {
            t("Hide", "Nascondi")
        } else {
            t("Show", "Mostra")
        };
        let clip_label = if self.clipboard_watch {
            t("Clipboard: ON", "Appunti: ON")
        } else {
            t("Clipboard: OFF", "Appunti: OFF")
        };

        vec![
            StandardItem {
                label: show_hide_label.into(),
                activate: Box::new(|this: &mut Self| {
                    let _ = this.tx.send(TrayCommand::ToggleWindow);
                }),
                ..Default::default()
            }
            .into(),
            StandardItem {
                label: clip_label.into(),
                activate: Box::new(|this: &mut Self| {
                    let _ = this.tx.send(TrayCommand::ToggleClipboard);
                }),
                ..Default::default()
            }
            .into(),
            MenuItem::Separator,
            StandardItem {
                label: t("Resume all", "Riprendi tutti").into(),
                activate: Box::new(|this: &mut Self| {
                    let _ = this.tx.send(TrayCommand::ResumeAll);
                }),
                ..Default::default()
            }
            .into(),
            StandardItem {
                label: t("Pause all", "Pausa tutti").into(),
                activate: Box::new(|this: &mut Self| {
                    let _ = this.tx.send(TrayCommand::PauseAll);
                }),
                ..Default::default()
            }
            .into(),
            MenuItem::Separator,
            StandardItem {
                label: t("Quit", "Esci").into(),
                activate: Box::new(|this: &mut Self| {
                    let _ = this.tx.send(TrayCommand::Quit);
                }),
                ..Default::default()
            }
            .into(),
        ]
    }
}

pub fn spawn_kde_tray(tx: UnboundedSender<TrayCommand>) -> ksni::Handle<CatchyAllTray> {
    let idle = t(
        "Idle — no active downloads",
        "In attesa — nessun download attivo",
    )
    .to_string();
    let service = ksni::TrayService::new(CatchyAllTray {
        tx,
        clipboard_watch: false,
        window_open: true,
        tooltip_desc: idle,
    });
    let handle = service.handle();
    service.spawn();
    handle
}
