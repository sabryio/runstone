use serde::de::DeserializeOwned;
use serde::Serialize;

/// SRP: an Event is just a typed name + payload. Publishing an event never
/// needs to know which workflows subscribe (OCP: new subscribers register
/// elsewhere without this trait or the publisher changing).
pub trait Event: Serialize + DeserializeOwned + Send + Sync + 'static {
    const NAME: &'static str;
}
