//! The language of the texts shown to the user: English, or Italian if chosen in the settings.
use crate::models::Language;
use std::sync::atomic::{AtomicBool, Ordering};

static ITALIAN: AtomicBool = AtomicBool::new(false);

/// Applies to the whole process.
pub fn set_language(language: Language) {
    ITALIAN.store(language == Language::It, Ordering::Relaxed);
}

pub fn is_italian() -> bool {
    ITALIAN.load(Ordering::Relaxed)
}

/// Picks the text in the current language.
pub fn t(en: &'static str, it: &'static str) -> &'static str {
    if is_italian() { it } else { en }
}

/// Like `format!`, with the English and the Italian format string: `tr!("{n} files", "{n} file")`.
#[macro_export]
macro_rules! tr {
    ($en:literal, $it:literal $($args:tt)*) => {
        if $crate::i18n::is_italian() {
            format!($it $($args)*)
        } else {
            format!($en $($args)*)
        }
    };
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn english_unless_italian_is_chosen() {
        let parse = |s: &str| serde_json::from_str::<Language>(s).unwrap();
        // Settings saved before the choice was only between the two
        assert_eq!(parse("\"auto\""), Language::En);
        assert_eq!(parse("\"it\""), Language::It);
        assert_eq!(Language::default(), Language::En);
        assert_eq!(t("Folder", "Cartella"), "Folder");
        let n = 2;
        assert_eq!(
            tr!("{n} files in {}", "{n} file in {}", "x"),
            "2 files in x"
        );
    }
}
