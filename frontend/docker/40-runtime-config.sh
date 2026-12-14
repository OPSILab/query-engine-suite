#!/bin/sh
# Run by the nginx image at every start of the container (/docker-entrypoint.d): the settings of a deployment given
# as environment variables, so that its urls stay out of the repository and out of the image.
#
#   CONFIG_OVERRIDES  a JSON object merged into assets/config.json (objects merged key by key, the rest replaced), e.g.
#                     {"dashboardBaseURL": "https://example.org/qe", "queryEngineBaseUrl": "https://example.org/qe-api"}
#   BASE_HREF         the path the frontend is served at (the <base href> of index.html), e.g. /qe-frontend/: the
#                     same image under another path of the reverse proxy, without building it again
#
# Without them nothing changes. Always from the files of the image (kept as *.orig the first time): removing a
# variable and restarting brings the original value back. A config.json mounted read-only is left as it is (a warning).

# no set -e: a failure here leaves a file as it is, it never stops the frontend from starting
set -u
HTML="${HTML_ROOT:-/usr/share/nginx/html}" # HTML_ROOT: tests
CONFIG="$HTML/assets/config.json"
INDEX="$HTML/index.html"
ME="40-runtime-config"

if [ -n "${CONFIG_OVERRIDES:-}" ]; then
    if ! printf '%s' "$CONFIG_OVERRIDES" | jq -e 'type == "object"' > /dev/null 2>&1; then
        echo "$ME: CONFIG_OVERRIDES is not a JSON object: config.json left as it is" >&2
    elif [ ! -w "$CONFIG" ]; then
        echo "$ME: $CONFIG cannot be written (mounted read-only?): CONFIG_OVERRIDES not applied" >&2
    else
        [ -f "$CONFIG.orig" ] || cp "$CONFIG" "$CONFIG.orig"
        jq --argjson overrides "$CONFIG_OVERRIDES" '. * $overrides' "$CONFIG.orig" > "$CONFIG.tmp"
        cat "$CONFIG.tmp" > "$CONFIG"
        rm -f "$CONFIG.tmp"
        echo "$ME: config.json: $(printf '%s' "$CONFIG_OVERRIDES" | jq -r 'keys | join(", ")') from CONFIG_OVERRIDES"
    fi
elif [ -f "$CONFIG.orig" ] && [ -w "$CONFIG" ]; then
    cat "$CONFIG.orig" > "$CONFIG"
fi

if [ -n "${BASE_HREF:-}" ] || [ -f "$INDEX.orig" ]; then
    [ -f "$INDEX.orig" ] || cp "$INDEX" "$INDEX.orig"
    if [ -n "${BASE_HREF:-}" ]; then
        case "$BASE_HREF" in
            */) href="$BASE_HREF" ;;
            *) href="$BASE_HREF/" ;;
        esac
        case "$href" in
            /*) ;;
            *) href="/$href" ;;
        esac
        # the path only: no characters that would break the tag or the sed expression
        if printf '%s' "$href" | grep -q '[^A-Za-z0-9/._~-]'; then
            echo "$ME: BASE_HREF \"$BASE_HREF\" has characters that are not allowed: index.html left as it is" >&2
            cat "$INDEX.orig" > "$INDEX"
        else
            sed "s|<base href=\"[^\"]*\"|<base href=\"$href\"|" "$INDEX.orig" > "$INDEX"
            echo "$ME: index.html served at $href (BASE_HREF)"
        fi
    else
        cat "$INDEX.orig" > "$INDEX"
    fi
fi
