mod bench;
mod cli;
mod doctor;
mod init;
mod monitor;
mod raw;
#[cfg(test)]
mod tests;
mod topology;

pub(crate) use usb4_rdma_ctl::common::{
    parse_byte_size, parse_byte_size_usize, resolve_optional_socket, resolve_socket,
};

use clap::Parser;
use cli::{Cli, Command};
use doctor::cmd_doctor;
use init::{CoupleOpts, InitOpts, cmd_couple, cmd_init, cmd_teardown};
use monitor::cmd_monitor;
use topology::cmd_topology;

fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    let as_json = cli.json;
    match cli.command {
        Command::Bench(command) => bench::run(command),
        Command::Doctor {
            sysfs,
            configfs,
            require_40g,
            json,
        } => cmd_doctor(&sysfs, &configfs, require_40g, as_json || json),
        Command::Init {
            service,
            all,
            name,
            in_hopid,
            out_hopid,
            ring_size,
            throttling_ns,
            busy_poll,
            reset,
            teardown,
            apply,
            configfs,
            sysfs,
            json,
        } => {
            let as_json = as_json || json;
            if teardown {
                cmd_teardown(service, all, name, &configfs, &sysfs, apply, as_json)
            } else {
                cmd_init(InitOpts {
                    service,
                    all,
                    name,
                    in_hopid,
                    out_hopid,
                    ring_size,
                    throttling_ns,
                    busy_poll,
                    reset,
                    apply,
                    configfs: &configfs,
                    sysfs: &sysfs,
                    as_json,
                })
            }
        }
        Command::Couple {
            name,
            left,
            right,
            reset,
            teardown,
            apply,
            configfs,
            json,
        } => cmd_couple(CoupleOpts {
            name,
            left,
            right,
            reset,
            teardown,
            apply,
            configfs: &configfs,
            as_json: as_json || json,
        }),
        Command::Monitor {
            socket,
            links,
            json,
        } => cmd_monitor(socket, links, as_json || json),
        Command::Topology(command) => cmd_topology(command, as_json),
    }
}
