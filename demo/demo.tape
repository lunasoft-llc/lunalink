# VHS tape for docs/assets/demo.gif: the store-and-forward demo in about 15 seconds.
# Run it from the repository root; see "Record the GIF" in demo/README.md.

Output docs/assets/demo.gif

Require docker

Set Shell "bash"
Set FontFamily "JetBrains Mono"
Set FontSize 18
Set Width 1280
Set Height 800
Set Padding 24
Set Theme "Catppuccin Mocha"
Set TypingSpeed 45ms
Set PlaybackSpeed 1.0

# Build the images off camera and shorten the scenario: 150 batches per node, links cut after 2 s for 3 s.
Hide
Type "export PS1='$ ' COMPOSE_PROGRESS=quiet COMPOSE_MENU=false DEMO_BATCHES=150 CUT_AFTER=2 CUT_FOR=3"
Enter
Type "cd demo && docker compose build -q && docker compose down -v >/dev/null 2>&1; clear"
Enter
Wait@600s /^\$$/
Show

Type "docker compose up"
Sleep 400ms
Enter
Wait@120s /^\$$/
Sleep 3s

Hide
Type "docker compose down >/dev/null 2>&1"
Enter
Wait@60s /^\$$/
