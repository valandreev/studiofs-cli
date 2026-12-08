//! Mounted two-client smoke scenario backed by a Redis-compatible metadata server.

use super::smoke_outage::validate_mounted_smoke;
use super::*;

/// Mounted two-client smoke scenario backed by a Redis-compatible metadata server.
pub const REDIS_MULTI_CLIENT_SMOKE: &str = "redis-multi-client-smoke";

#[derive(Debug, Clone, Copy)]
pub(in crate::scenario) struct RedisMultiClientSmoke;

impl Scenario for RedisMultiClientSmoke {
    fn definition(&self) -> ScenarioDefinition {
        ScenarioDefinition {
            name: REDIS_MULTI_CLIENT_SMOKE,
            description: "mounted two-client smoke scenario backed by Redis-compatible metadata",
            requires_studiofs_bin: true,
        }
    }

    fn setup(&self, context: &ScenarioContext) -> Result<(), ScenarioError> {
        fs::create_dir_all(&context.scenario_dir)?;
        Ok(())
    }

    fn run(&self, context: &ScenarioContext) -> Result<(), ScenarioError> {
        let config = context.client_controller_config.as_ref().ok_or_else(|| {
            ScenarioError::Io(io::Error::other(
                "the Redis smoke requires client controller configuration",
            ))
        })?;
        let mut controller =
            MultiClientController::new(config.clone(), SystemClientProcessExecutor);
        run_mounted_smoke_with_driver(
            context,
            &mut controller,
            SMOKE_CONVERGENCE_TIMEOUT,
            SMOKE_CONVERGENCE_POLL_INTERVAL,
        )?;
        Ok(())
    }

    fn validate(&self, context: &ScenarioContext) -> Result<Vec<String>, ScenarioError> {
        validate_mounted_smoke(context, REDIS_MULTI_CLIENT_SMOKE, false)
    }

    fn cleanup(&self, _context: &ScenarioContext) -> Result<(), ScenarioError> {
        Ok(())
    }
    fn supported_meta_backends(&self) -> &'static [MetaBackend] {
        &[MetaBackend::Valkey]
    }
}
