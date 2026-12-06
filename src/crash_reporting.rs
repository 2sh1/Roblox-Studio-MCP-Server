pub fn set(verbose: bool) {
    if verbose {
        let report = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            eprintln!(
                "StudioMCP-Rebuilt process {} stopped unexpectedly.",
                std::process::id()
            );
            report(info);
        }));
    }
}
