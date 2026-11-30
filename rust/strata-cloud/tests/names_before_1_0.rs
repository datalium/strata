//! The names `datalium-strata-cloud` had before 1.0 still compile,
//! deprecated, as aliases of .NET's names, which they now have
//! (`design/52-API-Review-1.0.md`, R7 and AR-CH-12). The test allows
//! `deprecated` for itself only; everything else uses the new names.

use std::time::Duration;

use datalium_strata_cloud::{
    CloudDecisionPage, CloudDecisionQuery, StrataCloudDecisions, StrataCloudOptions,
    StrataCloudRetryPolicy,
};

#[test]
#[allow(deprecated)]
fn the_clients_names() {
    use datalium_strata_cloud::{DecisionPage, DecisionQuery, Decisions, RetryPolicy};

    let retry: StrataCloudRetryPolicy = RetryPolicy::new().with_max_attempts(6);
    assert_eq!(retry.max_attempts(), 6);

    let query: CloudDecisionQuery = DecisionQuery::new().with_wait(Duration::from_secs(1));
    assert_eq!(query.wait, Duration::from_secs(1));

    let decisions: Decisions =
        StrataCloudDecisions::new(StrataCloudOptions::new("http://localhost:9820", "key"))
            .expect("the options are valid");
    let _: StrataCloudDecisions = decisions;

    fn page(_: Option<DecisionPage>) -> Option<CloudDecisionPage> {
        None
    }
    assert!(page(None).is_none());
}
