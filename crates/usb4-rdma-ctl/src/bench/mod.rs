use anyhow::Context as _;

mod helpers;
mod proto;
mod stats;
use helpers::*;
mod server;
use server::*;
mod client;
#[cfg(test)]
mod tests;

pub(crate) use client::run;
pub(crate) use helpers::Command;
