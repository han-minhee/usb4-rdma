use anyhow::Context as _;

mod helpers;
mod proto;
mod stats;
#[allow(unused_imports)]
use helpers::*;
mod server;
#[allow(unused_imports)]
use server::*;
mod client;
#[allow(unused_imports)]
use client::*;
#[cfg(test)]
mod tests;

pub(crate) use client::run;
pub(crate) use helpers::Command;
