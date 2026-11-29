# Manual without Docker

pnpm run devServer -- --port 8440
pnpm run devWeb -- --port 8440 --webPort 1337

pnpm run devServer -- --port 8441 --knownPort 8440
pnpm run devServer -- --port 8444 --knownPort 8440
pnpm run devServer -- --port 8446 --knownPort 8440
pnpm run devServer -- --port 8448 --knownPort 8440
pnpm run devServer -- --port 8450 --knownPort 8440

pnpm run client -- insert --port 8440 --id 2
pnpm run client -- lookup --port 8440 --id 2
pnpm run client -- insert --port 8440 --id 5 --displayName "Alvaro is cool" --reputation 99 --aboutMe "I'm so cool I need no description"
pnpm run client -- lookup --port 8440 --id 5
pnpm run client -- edit --port 8440 --id 5 --displayName "Alvaro is cool" --reputation 1 --aboutMe "I'm not cool"
pnpm run client -- lookup --port 8440 --id 5
pnpm run client -- remove --port 8440 --id 2
pnpm run client -- remove --port 8440 --id 5

To insert a subset of StackOverflow Users
pnpm run client -- bulkInsert --path ./data/tinyUsers.json

To insert all StackOverflow users, place the Users XML at data/users.xml
and generate the JSON (neither file is committed; see data/cleanData.ts):
pnpm run cleanData
pnpm run client -- bulkInsert --path ./data/users.json

# Manual with Docker

`WebDockerfile` is the web UI. `ClientDockerfile` is the CLI. Containers on a shared network reach each other by name; the node listens on 1337 inside that network.

docker build -t bushidocodes/chord -f ./NodeDockerfile .
docker build -t bushidocodes/chordweb -f ./WebDockerfile .

docker network create chord
docker run -d --name node_primary --network chord -p 8440:1337 --init bushidocodes/chord --host node_primary --knownHost node_primary --knownPort 1337
docker run -d --name node_secondary --network chord --init bushidocodes/chord --knownHost node_primary --knownPort 1337
docker run -d --name chordweb --network chord -p 1337:1337 --init bushidocodes/chordweb --host node_primary --port 1337 --webPort 1337

# Automatic with Docker

docker-compose up --scale node_secondary=5 --build -d

When running, you can auto-scale the nodes up as down using the following:
docker-compose up --scale node_secondary=10 -d

And if on Linux:
google-chrome -incognito --password-store=basic --new-window http://localhost:1337 &

When complete, cleanup with
docker-compose down
