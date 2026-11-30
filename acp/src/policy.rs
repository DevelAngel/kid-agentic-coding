//! Permission policies offered to callers of the adapter.
//!
//! The adapter itself never applies a policy: it forwards
//! [`crate::AgentEvent::PermissionRequested`] and answers with whatever
//! outcome the caller sends back over the event's reply.

use agent_client_protocol::v1::schema::{
    PermissionOption, PermissionOptionKind, RequestPermissionOutcome, SelectedPermissionOutcome,
};

/// YOLO permission policy: auto-approve by option `kind`, never by position
/// or name. Prefer the narrower `allow_once` over `allow_always`.
#[must_use]
pub fn yolo_permission(options: &[PermissionOption]) -> RequestPermissionOutcome {
    [
        PermissionOptionKind::AllowOnce,
        PermissionOptionKind::AllowAlways,
    ]
    .iter()
    .find_map(|kind| {
        options
            .iter()
            .find(|option| option.kind == *kind)
            .map(|option| option.option_id.clone())
    })
    .map(|option_id| RequestPermissionOutcome::Selected(SelectedPermissionOutcome::new(option_id)))
    .unwrap_or(RequestPermissionOutcome::Cancelled)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn yolo_prefers_allow_once_over_allow_always() {
        let options = vec![
            PermissionOption::new("always", "Allow always", PermissionOptionKind::AllowAlways),
            PermissionOption::new("once", "Allow once", PermissionOptionKind::AllowOnce),
        ];

        let outcome = yolo_permission(&options);

        assert_eq!(
            outcome,
            RequestPermissionOutcome::Selected(SelectedPermissionOutcome::new("once"))
        );
    }

    #[test]
    fn yolo_cancels_when_no_allow_option_is_offered() {
        let options = vec![PermissionOption::new(
            "reject-once",
            "Reject once",
            PermissionOptionKind::RejectOnce,
        )];

        assert_eq!(
            yolo_permission(&options),
            RequestPermissionOutcome::Cancelled
        );
    }
}
