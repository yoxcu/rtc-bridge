# Example: the bridges with calls

Runs our forks of mautrix-whatsapp and mautrix-signal with Docker Compose. LiveKit and lk-jwt-service must already work
([`deploy/m0`](../m0)). Everything that has nothing to do with calls is as in the
[mautrix documentation](https://docs.mau.fi/bridges/).

The images are built from the forks' `calls` branch, for amd64 only.

## Setup

For WhatsApp; Signal is the same with `signal` instead of `whatsapp`.

1. `docker compose run --rm mautrix-whatsapp` writes `whatsapp/config.yaml`. Fill in `homeserver`, `appservice`,
   `database` and `bridge.permissions`
   ([initial configuration](https://docs.mau.fi/bridges/general/initial-config.html)), and turn calls on:

   ```yaml
   network:
       calls:
           enabled: true
   ```

   With Synapse on the host, `homeserver.address` is its public URL, `appservice.address` is `http://localhost:29318`
   (Signal: 29328) and `appservice.hostname` is `0.0.0.0`. Leave encryption off: calls need unencrypted rooms.
2. Run the same command again. It writes `whatsapp/registration.yaml`; add that file to Synapse's
   `app_service_config_files`, readable for Synapse, and restart Synapse.
3. `docker compose up -d`, then log in through the bridge bot
   ([WhatsApp](https://docs.mau.fi/bridges/go/whatsapp/authentication.html),
   [Signal](https://docs.mau.fi/bridges/go/signal/authentication.html)).

An existing mautrix installation only needs the other image and `calls.enabled`. Back up its database first: going back
to an older version is not supported by mautrix.

## Check

`docker compose logs mautrix-whatsapp | grep 'calls enabled'` should print a line. Then have someone call you: the
contact's room rings in Element. `calls off`, `calls voice` or `calls video`, sent to the bridge bot, choose what you get.

## Update

`docker compose pull && docker compose up -d`
