pub(crate) const ACCOUNT: &str = "grovetest3";
pub(crate) const CONTAINER: &str = "rockstream-g2-qualification";

pub(crate) fn is_authorized(account: &str, container: &str) -> bool {
    account == ACCOUNT && container == CONTAINER
}
