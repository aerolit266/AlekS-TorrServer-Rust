//! Explicit opt-in configuration for experimental rolling RAM storage.
use anyhow::{Context, Result, ensure};
use crate::ram_storage::Factory;

#[derive(Debug, PartialEq, Eq)]
pub struct RamConfig {
    pub cap_mib: usize,
    pub slots: usize,
    pub minimum_mib: usize,
}

impl RamConfig {
    pub fn parse(mode: Option<&str>, cap: Option<&str>, slots: Option<&str>, minimum: Option<&str>) -> Result<Option<Self>> {
        match mode {
            None | Some("off") => return Ok(None),
            Some("elastic") => {}
            _ => anyhow::bail!("TORRSERVER_RS_RAM_MODE must be off or elastic"),
        }
        let number = |value: Option<&str>, default: usize, name: &str| -> Result<usize> {
            value.map(|v| v.parse::<usize>().with_context(|| format!("invalid {name}"))).unwrap_or(Ok(default))
        };
        let cap_mib = number(cap, 32, "RAM cap")?;
        let slots = number(slots, 1, "RAM slots")?;
        let minimum_mib = number(minimum, 8, "RAM minimum")?;
        ensure!((1..=1024).contains(&cap_mib) && slots > 0 && minimum_mib > 0,
            "invalid RAM budget");
        ensure!(minimum_mib.checked_mul(slots).is_some_and(|n| n <= cap_mib),
            "protected RAM exceeds total cap");
        Ok(Some(Self { cap_mib, slots, minimum_mib }))
    }

    pub fn from_env() -> Result<Option<Self>> {
        let read = |key| match std::env::var(key) {
            Ok(v) => Ok(Some(v)),
            Err(std::env::VarError::NotPresent) => Ok(None),
            Err(e) => Err(e),
        };
        let mode = read("TORRSERVER_RS_RAM_MODE")?;
        let cap = read("TORRSERVER_RS_RAM_MIB")?;
        let slots = read("TORRSERVER_RS_RAM_SLOTS")?;
        let minimum = read("TORRSERVER_RS_RAM_MIN_MIB")?;
        Self::parse(mode.as_deref(), cap.as_deref(), slots.as_deref(), minimum.as_deref())
    }

    pub fn factory(&self) -> Result<Factory> {
        Factory::rolling_elastic_suspending(self.cap_mib * 1024 * 1024,
            self.slots, self.minimum_mib * 1024 * 1024)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test] fn default_is_unchanged() {
        assert!(RamConfig::parse(None, None, None, None).unwrap().is_none());
        assert!(RamConfig::parse(Some("off"), None, None, None).unwrap().is_none());
    }
    #[test] fn validates_budgets() {
        assert!(RamConfig::parse(Some("elastic"), Some("8"), Some("2"), Some("8")).is_err());
        assert!(RamConfig::parse(Some("elastic"), Some("0"), None, None).is_err());
        assert!(RamConfig::parse(Some("elastic"), Some("999999999999999999999999"), None, None).is_err());
        assert!(RamConfig::parse(Some("bad"), None, None, None).is_err());
        assert!(RamConfig::parse(Some("elastic"), None, None, None).unwrap().unwrap().factory().is_ok());
    }
}
