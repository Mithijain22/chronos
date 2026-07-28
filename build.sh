#!/usr/bin/env bash
# Compiles the whole project (main sources + test sources) into ./out.
# No external dependencies are used anywhere in this project (see README for why),
# so this is just javac -- no Maven/Gradle needed.
set -euo pipefail
cd "$(dirname "$0")"
rm -rf out
mkdir -p out
echo "Compiling main sources..."
javac -d out $(find src -name "*.java")
echo "Compiling test sources..."
javac -cp out -d out $(find test -name "*.java")
echo "Build OK -> ./out"
