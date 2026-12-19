use super::*;
pub fn clustered_live() -> DesiredInstance {
    let mut clustered = live_instance("eeee11110004", "talk2");
    clustered.cluster = Some(kindling_core::proto::ClusterSpec {
        run_id: "run".to_string(),
        rank: 0,
        peers: vec![],
        verbs: vec![],
        launch_at: None,
        mentat: None,
    });
    clustered
}
