use crate::i18n::ResolvedLang;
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

pub struct CachyAllTray {
    tx: UnboundedSender<TrayCommand>,
    pub clipboard_watch: bool,
    pub window_open: bool,
    pub lang: ResolvedLang,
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

impl ksni::Tray for CachyAllTray {
    fn id(&self) -> String {
        "org.cachyall.CachyAll".into()
    }

    fn title(&self) -> String {
        "CachyAll".into()
    }

    fn icon_name(&self) -> String {
        String::new()
    }

    fn icon_pixmap(&self) -> Vec<ksni::Icon> {
        make_tray_pixmap()
    }

    fn tool_tip(&self) -> ksni::ToolTip {
        ksni::ToolTip {
            title: "CachyAll".into(),
            description: self.tooltip_desc.clone(),
            icon_name: String::new(),
            icon_pixmap: Vec::new(),
        }
    }

    fn activate(&mut self, _x: i32, _y: i32) {
        let _ = self.tx.send(TrayCommand::ToggleWindow);
    }

    fn menu(&self) -> Vec<MenuItem<Self>> {
        let l = self.lang;
        let show_hide_label = if self.window_open {
            l.t("Nascondi", "Hide")
        } else {
            l.t("Mostra", "Show")
        };
        let clip_label = if self.clipboard_watch {
            l.t("Appunti: ON", "Clipboard: ON")
        } else {
            l.t("Appunti: OFF", "Clipboard: OFF")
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
                label: l.t("Riprendi tutti", "Resume all").into(),
                activate: Box::new(|this: &mut Self| {
                    let _ = this.tx.send(TrayCommand::ResumeAll);
                }),
                ..Default::default()
            }
            .into(),
            StandardItem {
                label: l.t("Pausa tutti", "Pause all").into(),
                activate: Box::new(|this: &mut Self| {
                    let _ = this.tx.send(TrayCommand::PauseAll);
                }),
                ..Default::default()
            }
            .into(),
            MenuItem::Separator,
            StandardItem {
                label: l.t("Esci", "Quit").into(),
                activate: Box::new(|this: &mut Self| {
                    let _ = this.tx.send(TrayCommand::Quit);
                }),
                ..Default::default()
            }
            .into(),
        ]
    }
}

pub fn spawn_kde_tray(
    tx: UnboundedSender<TrayCommand>,
    lang: ResolvedLang,
) -> ksni::Handle<CachyAllTray> {
    let idle = lang
        .t(
            "In attesa — nessun download attivo",
            "Idle — no active downloads",
        )
        .to_string();
    let service = ksni::TrayService::new(CachyAllTray {
        tx,
        clipboard_watch: false,
        window_open: true,
        lang,
        tooltip_desc: idle,
    });
    let handle = service.handle();
    service.spawn();
    handle
}
