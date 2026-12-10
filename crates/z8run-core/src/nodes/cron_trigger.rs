//! # Cron Trigger Node
//!
//! Triggers flow execution on a schedule using cron expressions.
//! Generates an initial message at each scheduled time.

use crate::configure_fields;
use crate::cron::CronSchedule;
use crate::engine::NodeExecutor;
use crate::message::FlowMessage;
use crate::node_factory;
use crate::utils::node_helpers::require_non_empty;
use crate::Z8Result;
use serde_json::{json, Value};
use tracing::info;

pub struct CronTriggerNode {
    cron_expression: String,
    timezone: String,
    payload: Value,
    name: String,
}

#[async_trait::async_trait]
impl NodeExecutor for CronTriggerNode {
    async fn process(&self, msg: FlowMessage) -> Z8Result<Vec<FlowMessage>> {
        info!(
            node = %self.name,
            cron = %self.cron_expression,
            tz = %self.timezone,
            "Cron trigger fired"
        );

        let trigger_payload = json!({
            "trigger": "cron",
            "cron": self.cron_expression,
            "timezone": self.timezone,
            "timestamp": chrono::Utc::now().to_rfc3339(),
            "payload": self.payload,
        });

        let out = msg.derive(msg.source_node, "output", trigger_payload);
        Ok(vec![out])
    }

    async fn configure(&mut self, config: Value) -> Z8Result<()> {
        configure_fields!(config, self,
            "cron" => cron_expression: str,
            "timezone" => timezone: str,
            "payload" => payload: value,
            "name" => name: str,
        );
        Ok(())
    }

    async fn validate(&self) -> Z8Result<()> {
        require_non_empty(&self.cron_expression, "Cron expression is required")?;
        // The same parser the scheduler computes fire times with, so a trigger
        // that validates is one that can be scheduled.
        self.cron_expression
            .parse::<CronSchedule>()
            .map_err(|e| crate::Z8Error::Internal(format!("Invalid cron expression: {e}")))?;
        crate::cron::timezone(&self.timezone).map_err(crate::Z8Error::Internal)?;
        Ok(())
    }

    fn node_type(&self) -> &str {
        "cron-trigger"
    }
}

node_factory!(CronTriggerNodeFactory, CronTriggerNode, "cron-trigger", {
    cron_expression: "0 * * * *".to_string(),
    timezone: "UTC".to_string(),
    payload: json!({}),
    name: "Cron Trigger".to_string()
});

#[cfg(test)]
mod tests {
    use super::*;

    async fn validated(cron: &str, tz: &str) -> Z8Result<()> {
        let mut n = CronTriggerNode {
            cron_expression: String::new(),
            timezone: String::new(),
            payload: json!({}),
            name: "t".into(),
        };
        n.configure(json!({"cron": cron, "timezone": tz})).await?;
        n.validate().await
    }

    #[tokio::test]
    async fn validation_uses_the_scheduling_parser() {
        assert!(validated("0 9 * * 1-5", "Europe/Berlin").await.is_ok());
        // field count was the only check before: these passed and could never be scheduled
        assert!(validated("99 * * * *", "UTC").await.is_err());
        assert!(validated("0 0 * * * 2027", "UTC").await.is_err());
        assert!(validated("0 9 * * 1-5", "Mars/Olympus").await.is_err());
    }
}
