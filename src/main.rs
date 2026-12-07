// Copyright 2026 tyranitar-mega
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::error::Error;

use clap::Parser;
use scopedb_practice::CliArgs;
use scopedb_practice::CliCommand;
use scopedb_practice::Config;
use scopedb_practice::run_bulk_import;
use scopedb_practice::run_permission_tests;

fn main() {
    if let Err(err) = try_main() {
        eprintln!("Error: {err}");
        std::process::exit(1);
    }
}

fn try_main() -> Result<(), Box<dyn Error>> {
    let cli = CliArgs::parse();
    match cli.command {
        Some(CliCommand::Permissions {
            mode,
            transport,
            args,
        }) => {
            let config = Config::from_env_and_permission_args(args)?;
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?;
            let report = runtime.block_on(run_permission_tests(&config, mode, transport))?;
            if report.failed_count() > 0 {
                return Err(format!(
                    "{} of {} API checks failed in {} mode",
                    report.failed_count(),
                    report.results.len(),
                    mode
                )
                .into());
            }
        }
        None => {
            let config = Config::from_env_and_bulk_args(cli.bulk)?;
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()?;
            runtime.block_on(run_bulk_import(&config))?;
        }
    }
    Ok(())
}
