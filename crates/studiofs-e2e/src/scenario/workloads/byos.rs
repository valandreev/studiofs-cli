//! Explicit acceptance for activation-capable debug builds only.
use crate::infra::MetaBackend;
use crate::scenario::{
    ALL_META_BACKENDS, Scenario, ScenarioContext, ScenarioDefinition, ScenarioError,
};

#[cfg(any(test, feature = "test-byos"))]
mod contract;
#[cfg(feature = "test-byos")]
mod fixture;
#[cfg(feature = "test-byos")]
mod live;

pub(crate) const NAME: &str = "mounted-byos";
pub(in crate::scenario) struct MountedByos;

fn prerequisite() -> ScenarioError {
    std::io::Error::other("mounted-byos needs disposable loopback Compose services, a BYOS-capable studiofs binary, and a studiofs-e2e binary built with --features test-byos").into()
}

impl Scenario for MountedByos {
    fn definition(&self) -> ScenarioDefinition {
        ScenarioDefinition {
            name: NAME,
            description: "mounted BYOS detach, replacement and maintenance isolation (disposable loopback Compose only)",
            requires_studiofs_bin: true,
        }
    }
    fn supported_meta_backends(&self) -> &'static [MetaBackend] {
        ALL_META_BACKENDS
    }
    fn setup(&self, ctx: &ScenarioContext) -> Result<(), ScenarioError> {
        std::fs::create_dir_all(&ctx.scenario_dir)?;
        #[cfg(feature = "test-byos")]
        {
            let config = ctx
                .client_controller_config
                .as_ref()
                .ok_or_else(prerequisite)?;
            let manifest: crate::report::RunManifest =
                serde_json::from_slice(&std::fs::read(ctx.sandbox.join("run.json"))?)?;
            let loopback = |raw: &str| {
                url::Url::parse(raw).is_ok_and(|url| url.host_str() == Some("127.0.0.1"))
            };
            if manifest.infra == crate::infra::InfraMode::Compose
                && loopback(&config.meta_dsn)
                && loopback(&config.s3.endpoint)
            {
                use crate::infra::{CommandExecutor, CommandSpec, SystemCommandExecutor};
                let output = SystemCommandExecutor.run(&CommandSpec {
                    program: config.studiofs_bin.display().to_string(),
                    args: vec!["internal".into(), "version-identities".into()],
                    env: vec![],
                    cwd: None,
                    timeout: Some(std::time::Duration::from_secs(15)),
                })?;
                if output.status == 0
                    && serde_json::from_str::<serde_json::Value>(&output.stdout).is_ok_and(
                        |report| {
                            report["identities"].as_array().is_some_and(|ids| {
                                ids.iter().any(|id| {
                                    id["name"] == "shared write requirement"
                                        && id["current"].as_u64().is_some_and(|v| v >= 2)
                                })
                            })
                        },
                    )
                {
                    return Ok(());
                }
            }
        }
        Err(prerequisite())
    }
    #[cfg(feature = "test-byos")]
    fn run(&self, ctx: &ScenarioContext) -> Result<(), ScenarioError> {
        live::run(ctx)
    }
    #[cfg(not(feature = "test-byos"))]
    fn run(&self, _: &ScenarioContext) -> Result<(), ScenarioError> {
        Err(prerequisite())
    }
    #[cfg(feature = "test-byos")]
    fn validate(&self, ctx: &ScenarioContext) -> Result<Vec<String>, ScenarioError> {
        live::validate(ctx)
    }
    #[cfg(not(feature = "test-byos"))]
    fn validate(&self, _: &ScenarioContext) -> Result<Vec<String>, ScenarioError> {
        Err(prerequisite())
    }
    fn cleanup(&self, _: &ScenarioContext) -> Result<(), ScenarioError> {
        Ok(())
    }
}
