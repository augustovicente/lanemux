//! Modes: named cost/policy envelopes selected by the model id.
//!
//! A mode is a named policy: cost ceiling, worst-case request cost, monthly
//! budget, quality floor and objective. M3 resolves it to an ordered candidate
//! set; the objectives live in [`crate::router`].

use crate::model::Pricing;

/// USD per million tokens. Provider catalogs report per-token prices, so the
/// conversion happens at the eligibility boundary.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct PriceCeiling {
    pub input: f64,
    pub output: f64,
}

impl PriceCeiling {
    pub const ZERO: Self = Self {
        input: 0.0,
        output: 0.0,
    };

    pub fn allows(&self, price: Pricing) -> bool {
        price.input_per_mtok() <= self.input + f64::EPSILON
            && price.output_per_mtok() <= self.output + f64::EPSILON
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Objective {
    Quality,
    Cost,
    Value,
}

impl Objective {
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "quality" => Some(Self::Quality),
            "cost" => Some(Self::Cost),
            "value" => Some(Self::Value),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Quality => "quality",
            Self::Cost => "cost",
            Self::Value => "value",
        }
    }
}

/// What a mode does with a model that has no quality evidence.
///
/// `Allow` keeps the model eligible and scores it with a confidence penalty;
/// `Strict` restores the pre-M12 behaviour where such a model is ineligible,
/// even if a low floor would otherwise admit it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum UnknownQuality {
    #[default]
    Allow,
    Strict,
}

impl UnknownQuality {
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "allow" => Some(Self::Allow),
            "strict" | "exclude" => Some(Self::Strict),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Allow => "allow",
            Self::Strict => "strict",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OnBudgetEnd {
    Degrade,
    Fail,
}

impl OnBudgetEnd {
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "degrade" => Some(Self::Degrade),
            "fail" => Some(Self::Fail),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Degrade => "degrade",
            Self::Fail => "fail",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Class {
    Auto,
    Fast,
    Smart,
    Long,
    Vision,
}

impl Class {
    pub const ALL: [Self; 5] = [
        Self::Auto,
        Self::Fast,
        Self::Smart,
        Self::Long,
        Self::Vision,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Fast => "fast",
            Self::Smart => "smart",
            Self::Long => "long",
            Self::Vision => "vision",
        }
    }

    pub fn from_suffix(value: &str) -> Option<Self> {
        match value {
            "auto" => Some(Self::Auto),
            "fast" => Some(Self::Fast),
            "smart" => Some(Self::Smart),
            "long" => Some(Self::Long),
            "vision" => Some(Self::Vision),
            _ => None,
        }
    }

    pub fn model_id(self, mode: &str) -> String {
        match self {
            Self::Auto => mode.to_owned(),
            _ => format!("{mode}-{}", self.as_str()),
        }
    }

    pub fn requirements(self) -> Requirements {
        match self {
            Self::Auto => Requirements {
                tools: true,
                vision: false,
                json_schema: false,
                min_context: Some(65_536),
            },
            Self::Fast => Requirements {
                tools: false,
                vision: false,
                json_schema: false,
                min_context: None,
            },
            Self::Smart => Requirements {
                tools: true,
                vision: false,
                json_schema: false,
                min_context: None,
            },
            Self::Long => Requirements {
                tools: false,
                vision: false,
                json_schema: false,
                min_context: Some(400_000),
            },
            Self::Vision => Requirements {
                tools: false,
                vision: true,
                json_schema: false,
                min_context: None,
            },
        }
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct Requirements {
    pub tools: bool,
    pub vision: bool,
    pub json_schema: bool,
    pub min_context: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct Mode {
    pub id: String,
    pub label: String,
    pub max_price: PriceCeiling,
    pub max_request_cost: Option<f64>,
    pub monthly_budget: f64,
    pub min_quality: f64,
    /// Whether a model with no quality evidence is eligible.
    pub unknown_quality: UnknownQuality,
    pub objective: Objective,
    pub on_budget_end: OnBudgetEnd,
}

impl Mode {
    /// A safe default for a custom `[modes.X]` block: free-like until the
    /// user opts into spending explicitly.
    pub fn default_for(id: &str) -> Self {
        Self {
            id: id.to_owned(),
            label: id.to_owned(),
            max_price: PriceCeiling::ZERO,
            max_request_cost: Some(0.0),
            monthly_budget: 0.0,
            min_quality: 0.0,
            unknown_quality: UnknownQuality::Allow,
            objective: Objective::Quality,
            on_budget_end: OnBudgetEnd::Fail,
        }
    }

    pub fn free() -> Self {
        Self {
            label: "Free".to_owned(),
            ..Self::default_for("free")
        }
    }

    /// The uncapped quality mode. `monthly_budget = 0` means "no budget cap"
    /// in the ledger, which is what keeps unknown-price models reachable here.
    pub fn best() -> Self {
        Self {
            id: "best".to_owned(),
            label: "Best available".to_owned(),
            max_price: PriceCeiling {
                input: 1_000.0,
                output: 1_000.0,
            },
            max_request_cost: None,
            monthly_budget: 0.0,
            min_quality: 0.0,
            unknown_quality: UnknownQuality::Allow,
            objective: Objective::Quality,
            on_budget_end: OnBudgetEnd::Fail,
        }
    }

    pub fn low() -> Self {
        Self {
            id: "low".to_owned(),
            label: "Low cost".to_owned(),
            max_price: PriceCeiling {
                input: 0.50,
                output: 1.50,
            },
            max_request_cost: Some(0.02),
            monthly_budget: 10.0,
            min_quality: 0.55,
            unknown_quality: UnknownQuality::Allow,
            objective: Objective::Cost,
            on_budget_end: OnBudgetEnd::Degrade,
        }
    }

    pub fn is_free(&self) -> bool {
        self.max_price == PriceCeiling::ZERO
            && self.max_request_cost == Some(0.0)
            && self.monthly_budget == 0.0
    }

    /// The built-in `free` mode is the one that must mean *unbounded*. A
    /// metered zero-price pool loses to any unmetered one here; `low`, `best`
    /// and custom modes are policies the user chose, so they score a metered
    /// model normally.
    pub fn prefers_unmetered(&self) -> bool {
        self.id == "free"
    }

    /// `free` admits only genuinely quota-free providers. A metered provider
    /// (finite allowance / plan quota) is excluded entirely, not merely
    /// demoted, so free mode cannot consume monthly or weekly quota.
    pub fn excludes_metered(&self) -> bool {
        self.id == "free"
    }

    pub fn model_ids(&self) -> Vec<(String, Class)> {
        Class::ALL
            .into_iter()
            .map(|class| (class.model_id(&self.id), class))
            .collect()
    }
}

impl Default for Mode {
    fn default() -> Self {
        Self::default_for("free")
    }
}
