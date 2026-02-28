use std::io::Read;
use std::process;

use clap::{Parser, Subcommand};
use mp_plan::{analyzer, parser};

#[derive(Parser)]
#[command(name = "mp-plan", about = "Spark physical plan parser and analyzer")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Parse a Spark physical plan and output the tree as JSON
    Parse {
        /// Input file (reads from stdin if omitted)
        #[arg(short, long)]
        file: Option<String>,
    },
    /// Analyze a Spark physical plan for inefficiencies
    Analyze {
        /// Input file (reads from stdin if omitted)
        #[arg(short, long)]
        file: Option<String>,
        /// Output as JSON
        #[arg(long)]
        json: bool,
    },
}

fn read_input(file: &Option<String>) -> String {
    match file {
        Some(path) => std::fs::read_to_string(path).unwrap_or_else(|e| {
            eprintln!("error: cannot read {path}: {e}");
            process::exit(1);
        }),
        None => {
            let mut buf = String::new();
            std::io::stdin().read_to_string(&mut buf).unwrap_or_else(|e| {
                eprintln!("error: cannot read stdin: {e}");
                process::exit(1);
            });
            buf
        }
    }
}

fn main() {
    let cli = Cli::parse();

    match cli.command {
        Command::Parse { file } => {
            let input = read_input(&file);
            let plan = parser::parse(&input).unwrap_or_else(|e| {
                eprintln!("error: {e}");
                process::exit(1);
            });
            println!("{}", serde_json::to_string_pretty(&plan).unwrap());
        }
        Command::Analyze { file, json } => {
            let input = read_input(&file);
            let plan = parser::parse(&input).unwrap_or_else(|e| {
                eprintln!("error: {e}");
                process::exit(1);
            });
            let findings = analyzer::analyze(&plan);

            if json {
                println!("{}", serde_json::to_string_pretty(&findings).unwrap());
            } else {
                if findings.is_empty() {
                    println!("✅ No issues found.");
                    return;
                }
                for (i, f) in findings.iter().enumerate() {
                    let icon = match f.severity {
                        analyzer::Severity::Critical => "🔴",
                        analyzer::Severity::Warning => "🟡",
                        analyzer::Severity::Info => "🔵",
                    };
                    println!("{icon} [{i}] {}", f.title);
                    println!("   {}", f.description);
                    println!("   💡 {}", f.suggestion);
                    println!("   📍 {}", f.location.join(" → "));
                    println!();
                }
                let critical = findings
                    .iter()
                    .filter(|f| f.severity == analyzer::Severity::Critical)
                    .count();
                let warnings = findings
                    .iter()
                    .filter(|f| f.severity == analyzer::Severity::Warning)
                    .count();
                let info = findings
                    .iter()
                    .filter(|f| f.severity == analyzer::Severity::Info)
                    .count();
                println!(
                    "Summary: {critical} critical, {warnings} warnings, {info} info ({} total)",
                    findings.len()
                );
            }
        }
    }
}
