use cachyall_core::Language;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResolvedLang {
    En,
    It,
}

impl ResolvedLang {
    pub fn from_setting(lang: Language) -> Self {
        match lang {
            Language::En => Self::En,
            Language::It => Self::It,
            Language::Auto => {
                let env_lang = std::env::var("LC_ALL")
                    .or_else(|_| std::env::var("LANG"))
                    .unwrap_or_default()
                    .to_ascii_lowercase();
                if env_lang.starts_with("it") {
                    Self::It
                } else {
                    Self::En
                }
            }
        }
    }

    pub fn t<'a>(self, it: &'a str, en: &'a str) -> &'a str {
        match self {
            Self::It => it,
            Self::En => en,
        }
    }
}
