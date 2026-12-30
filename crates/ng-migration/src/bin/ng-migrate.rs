#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match ng_migration::cli::run_cli(args).await {
        Ok(output) => println!("{output}"),
        Err(error) => {
            eprintln!("error: {error}");
            std::process::exit(1);
        }
    }
}
