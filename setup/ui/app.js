// The setup wizard in the browser: the steps of fields.js, the values read from the files (GET /api/state), the
// "Test" buttons (POST /api/check), the summary of the changes and the save (POST /api/save). Only the fields changed
// by the user are written (and those that depend on them).
(function () {
    const { STEPS } = window.SETUP_MODEL

    const TEXT = {
        it: {
            subtitle: "Configurazione guidata", next: "Avanti", back: "Indietro", test: "Prova", testing: "Prova in corso…",
            advanced: "Mostra anche le opzioni avanzate", generate: "Genera", show: "Mostra", hide: "Nascondi",
            computed: "Valore calcolato nel file:", replace: "Sostituisci", keep: "Tieni il valore del file",
            remove: "Rimuovi", entryNew: "Nuova voce", entryComputed: "Voce scritta come codice nel file (non modificabile qui)",
            files: "I file", file: "File", status: "Stato", exists: "esiste, viene aggiornato", created: "non esiste: verrà creato dal modello",
            via: "configurazione condivisa, in", notEditable: "non modificabile dalla configurazione guidata",
            shared: "Source-Connector e Query-Engine usano lo stesso file di configurazione: ogni valore comune viene scritto una volta sola.",
            noChanges: "Nessuna modifica: non c'è niente da salvare.", save: "Salva", saving: "Salvataggio…",
            savedTitle: "Configurazione salvata", backup: "copia di sicurezza", newFile: "creato",
            nextSteps: "E adesso", nextStepsText: "Riavvia i servizi perché leggano la nuova configurazione: con Docker, nella cartella di ciascun servizio, docker compose up -d (o restart); senza Docker, npm start in Source-Connector e Query-Engine. Il frontend legge il suo config.json all'apertura della pagina.",
            openFrontend: "Apri il frontend", close: "Chiudi la configurazione guidata", closed: "La configurazione guidata è chiusa: puoi chiudere questa scheda.",
            unsaved: "Ci sono modifiche non salvate", required: "Campo obbligatorio", invalidJson: "JSON non valido",
            invalidUrl: "Deve iniziare con http:// o https://", changed: "cambiata", masked: "•••••", unset: "(vuoto)",
            welcomeStart: "Iniziamo", tips: "Suggerimenti",
            tipsText: "Ogni passo ha una spiegazione e degli esempi. I pulsanti Prova controllano subito se un servizio risponde. Puoi saltare i passi che non ti servono e tornarci quando vuoi: niente viene scritto finché non premi Salva nell'ultimo passo.",
            loadError: "Impossibile leggere la configurazione", saveError: "Non salvato", stepDone: "fatto",
            fetchKey: "Prendi da Keycloak", fetching: "Lettura…",
            perFile: "Per file", partsDiffer: "I file hanno valori diversi per questa impostazione: sotto quello di ciascuno.",
            alignAll: "Usa il valore qui sopra per tutti", partComputed: "valore calcolato nel file, non modificabile qui",
            services: { fe: "Frontend", sc: "Source-Connector", qe: "Query-Engine" },
            driverMissing: "Il driver {pkg} non viene installato con la suite: senza, questa tabella non viene letta.",
            driverInstalled: "Driver {pkg} installato in: {where}.", driverPartly: "Manca ancora in: {where}.",
            driverInstall: "Installa il driver su questo computer", driverInstalling: "Installazione in corso, può richiedere qualche minuto…",
            driverDone: "Installato: riavvia il Source-Connector e il Query-Engine perché lo usino.", driverFailed: "Installazione non riuscita",
            driverDocker: "Con Docker un'installazione qui non entra nei container: costruisci le immagini con --build-arg SQL_DRIVERS=\"{pkg}\" (vedi la documentazione del connettore SQL).",
            search: "Cerca un'impostazione (Ctrl+K)", searchTitle: "Impostazioni trovate", searchNone: "Nessuna impostazione trovata.",
            searchHidden: "Trovate anche queste, non attive ora perché dipendono da un'altra impostazione (es. un connettore spento):",
            searchHint: "Cerca in tutti i passi, opzioni avanzate comprese, per nome, descrizione o chiave dei file (es. mapID, statusLog, presetSearches).",
            goToStep: "Vai al passo", advancedBadge: "avanzata", clearSearch: "Chiudi la ricerca", removedKey: "rimossa dal file",
            assistant: "Assistente", assistantTitle: "Assistente AI", assistantClose: "Chiudi l'assistente",
            assistantOff: "L'assistente è spento: scegli il provider e il modello dell'LLM (e la chiave, se serve) nel passo Funzionamento, gruppo Assistente AI.",
            assistantSetUp: "Configura l'assistente", assistantPlaceholder: "Cosa ti serve? Es. leggi la tabella public.orders del Postgres su db.example.org, database shop, ogni ora",
            assistantSend: "Invia", assistantThinking: "Sto pensando…", assistantPrivacy: "All'LLM vanno i campi della configurazione e i loro valori, senza password, chiavi, token e credenziali negli indirizzi. Non scrivere password nella richiesta: le inserisci tu nei campi.",
            assistantChanges: "Modifiche proposte", assistantApply: "Applica le modifiche scelte", assistantApplied: "Applicate: controllale nei passi e usa i pulsanti Prova. Niente viene scritto finché non salvi.",
            assistantNone: "Nessuna modifica proposta.", assistantDropped: "Scartate", assistantNewEntry: "nuova voce", assistantEntry: "voce",
            assistantWithout: "senza {keys}: scrivile tu nel campo", assistantClear: "Nuova conversazione", assistantError: "L'assistente non ha risposto", yes: "sì", no: "no"
        },
        en: {
            subtitle: "Guided setup", next: "Next", back: "Back", test: "Test", testing: "Testing…",
            advanced: "Show the advanced options too", generate: "Generate", show: "Show", hide: "Hide",
            computed: "Value computed in the file:", replace: "Replace", keep: "Keep the value of the file",
            remove: "Remove", entryNew: "New entry", entryComputed: "Entry written as code in the file (not editable here)",
            files: "The files", file: "File", status: "Status", exists: "exists, it is updated", created: "does not exist: it will be made from the template",
            via: "shared configuration, in", notEditable: "cannot be changed by the guided setup",
            shared: "Source-Connector and Query-Engine use the same configuration file: every common value is written once.",
            noChanges: "No changes: there is nothing to save.", save: "Save", saving: "Saving…",
            savedTitle: "Configuration saved", backup: "backup copy", newFile: "created",
            nextSteps: "What now", nextStepsText: "Restart the services so that they read the new configuration: with Docker, in the folder of each service, docker compose up -d (or restart); without Docker, npm start in Source-Connector and Query-Engine. The frontend reads its config.json when the page is opened.",
            openFrontend: "Open the frontend", close: "Close the guided setup", closed: "The guided setup is closed: you can close this tab.",
            unsaved: "There are unsaved changes", required: "Required", invalidJson: "Invalid JSON",
            invalidUrl: "It must start with http:// or https://", changed: "changed", masked: "•••••", unset: "(empty)",
            welcomeStart: "Let's start", tips: "Tips",
            tipsText: "Every step has an explanation and examples. The Test buttons check at once whether a service answers. You can skip the steps you do not need and come back whenever you want: nothing is written until you press Save in the last step.",
            loadError: "The configuration could not be read", saveError: "Not saved", stepDone: "done",
            fetchKey: "Get from Keycloak", fetching: "Reading…",
            perFile: "Per file", partsDiffer: "The files have different values for this setting: below the one of each.",
            alignAll: "Use the value above for all", partComputed: "value computed in the file, not editable here",
            services: { fe: "Frontend", sc: "Source-Connector", qe: "Query-Engine" },
            driverMissing: "The driver {pkg} is not installed with the suite: without it this table is not read.",
            driverInstalled: "Driver {pkg} installed in: {where}.", driverPartly: "Still missing in: {where}.",
            driverInstall: "Install the driver on this computer", driverInstalling: "Installing, it can take a few minutes…",
            driverDone: "Installed: restart the Source-Connector and the Query-Engine so that they use it.", driverFailed: "Installation failed",
            driverDocker: "With Docker an installation here does not get into the containers: build the images with --build-arg SQL_DRIVERS=\"{pkg}\" (see the documentation of the SQL connector).",
            search: "Search a setting (Ctrl+K)", searchTitle: "Settings found", searchNone: "No setting found.",
            searchHidden: "These were found too, not active now because they depend on another setting (e.g. a connector off):",
            searchHint: "Searches every step, advanced options included, by name, description or key of the files (e.g. mapID, statusLog, presetSearches).",
            goToStep: "Go to the step", advancedBadge: "advanced", clearSearch: "Close the search", removedKey: "removed from the file",
            assistant: "Assistant", assistantTitle: "AI assistant", assistantClose: "Close the assistant",
            assistantOff: "The assistant is off: choose the provider and the model of the LLM (and the key, if needed) in the Operations step, group AI assistant.",
            assistantSetUp: "Set up the assistant", assistantPlaceholder: "What do you need? E.g. read the table public.orders of the Postgres on db.example.org, database shop, every hour",
            assistantSend: "Send", assistantThinking: "Thinking…", assistantPrivacy: "The LLM gets the fields of the configuration and their values, without passwords, keys, tokens and credentials in addresses. Do not write passwords in the request: you type them in the fields.",
            assistantChanges: "Changes proposed", assistantApply: "Apply the changes chosen", assistantApplied: "Applied: check them in the steps and use the Test buttons. Nothing is written until you save.",
            assistantNone: "No change proposed.", assistantDropped: "Dropped", assistantNewEntry: "new entry", assistantEntry: "entry",
            assistantWithout: "without {keys}: type them in the field", assistantClear: "New conversation", assistantError: "The assistant did not answer", yes: "yes", no: "no"
        }
    }

    const ui = {
        lang: (() => { try { return localStorage.getItem("qe-setup-lang") || (navigator.language || "it").slice(0, 2) } catch { return "it" } })() == "en" ? "en" : "it",
        step: 0,
        advanced: false,
        server: null,      // GET /api/state
        values: {},        // field id -> value in the form
        original: {},      // field id -> value read
        computed: {},      // field id -> source of a value computed in the file (not replaced)
        replaced: {},      // field id -> true: the computed value is replaced
        checks: {},        // check key -> { ok, message } | "wait"
        saved: null,
        errors: {},
        drivers: null,     // GET /api/drivers: client -> { package, sc, qe }
        installing: {},    // client -> "wait" | the answer of POST /api/drivers
        open: new Set(),   // the entries opened by the user
        parts: {},         // field id -> the value of each of its files (partsOf), partsOriginal: as read
        partsOriginal: {},
        partsOpen: {},     // field id -> true: its files shown one by one
        fetching: {},      // field id -> "wait" | { ok, message } of its fetch button
        query: "",         // the search among the settings (header): not empty, its results instead of the step
        // the AI assistant (panel on the right, setup/lib/assistant.js): the conversation, the changes of its last answer
        assistant: { open: false, messages: [], busy: false, error: null, proposals: [], dropped: [], applied: false, draft: "" }
    }

    const t = key => TEXT[ui.lang][key] || key
    const tr = text => text && typeof text == "object" ? text[ui.lang] : text || ""
    const clone = value => value === undefined ? undefined : JSON.parse(JSON.stringify(value))
    const same = (a, b) => JSON.stringify(a ?? null) === JSON.stringify(b ?? null)
    const isComputed = v => v !== null && typeof v == "object" && typeof v.$computed == "string"
    const SECRET_KEY = /pass|secret|token|api[-_]?key|access[-_]?key|private[-_]?key|authorization/i

    function el(tag, attrs = {}, ...children) {
        const node = document.createElement(tag)
        for (const [key, value] of Object.entries(attrs)) {
            if (value === undefined || value === null || value === false) continue
            if (key.startsWith("on")) node.addEventListener(key.slice(2), value)
            else if (key == "class") node.className = value
            else if (key == "text") node.textContent = value
            else node.setAttribute(key, value === true ? "" : value)
        }
        for (const child of children.flat())
            if (child !== null && child !== undefined && child !== false)
                node.append(child instanceof Node ? child : document.createTextNode(String(child)))
        return node
    }

    // ---- reading the files

    function api(state) {
        return {
            layout: state.layout,
            get(file, ...path) {
                let value = state.files[file]?.values
                for (const key of path) {
                    if (value === null || typeof value != "object" || isComputed(value)) return undefined
                    value = value[key]
                }
                return value
            }
        }
    }

    const allFields = () => STEPS.flatMap(step => step.fields.filter(f => f.id))

    function readField(field, files) {
        if (field.read) return field.read(files)
        for (const [file, ...path] of field.targets || []) {
            const value = files.get(file, ...path)
            if (value !== undefined) return value
        }
        return undefined
    }

    function load(state) {
        ui.server = state
        const files = api(state)
        ui.values = {}; ui.original = {}; ui.computed = {}; ui.replaced = {}
        for (const field of allFields()) {
            let value = readField(field, files)
            // a key missing in the files: the value the services use then (field.default), not written unless changed
            if (value === undefined && field.default !== undefined) value = field.default
            if (isComputed(value)) {
                ui.computed[field.id] = value.$computed
                value = field.type == "entries" ? [] : ""
            }
            if (field.type == "entries" && !Array.isArray(value)) value = []
            if (field.type == "multi" && !Array.isArray(value)) value = []
            ui.values[field.id] = clone(value)
            ui.original[field.id] = clone(value)
            // the value of each file the field writes (shown with "Per file"; open by itself when they differ)
            const parts = partsOf(field)
            if (parts.length) {
                const values = parts.map(part => partRead(part, files)).map(v => v === undefined && field.default !== undefined ? field.default : v)
                ui.parts[field.id] = clone(values)
                ui.partsOriginal[field.id] = clone(values)
                ui.partsOpen[field.id] = partsDiffer(field)
            }
        }
    }

    // ---- the files of a field, one by one: one part per file it writes (field.parts, or its targets in more than one
    // file); in the shared layout Source-Connector and Query-Engine are one file, their same setting one part
    function partsOf(field) {
        if (!ui.server || ["entries", "multi", "hidden"].includes(field.type)) return []
        let parts
        if (field.parts) parts = field.parts.map(part => ({ ...part }))
        else if (!field.read && !field.write && new Set((field.targets || []).map(t => t[0])).size > 1)
            parts = field.targets.map(([file, ...path]) => ({ file, path, key: path.join(".") }))
        else return []
        const merged = []
        for (const part of parts) {
            const backend = file => file == "sc" || file == "qe"
            const same = ui.server.layout == "shared" && backend(part.file) && merged.find(m => backend(m.files[0]) && m.key == part.key)
            if (same) same.files.push(part.file)
            else merged.push({ ...part, files: [part.file] })
        }
        return merged.length > 1 ? merged : []
    }
    const partRead = (part, files) => part.read ? part.read(files, part.files[0]) : files.get(part.files[0], ...part.path)
    const partWrites = (part, value) => part.write ? part.write(value) : [{ path: part.path, value }]
    const partFromMain = (part, main) => part.fromMain ? part.fromMain(main) : main
    const partField = (field, part, index) => ({ id: `${field.id}__${index}`, type: part.type || field.type, options: part.options || field.options, label: field.label })
    // the files say something else than the value shown (a value computed in a file is not judged)
    function partsDiffer(field) {
        const parts = partsOf(field), values = ui.parts[field.id]
        if (!parts.length || !values) return false
        const main = normalized(field, ui.values[field.id])
        const plain = v => v === "" || v === undefined ? null : v // an empty value and a missing key: the same
        return parts.some((part, i) => !isComputed(values[i]) && !same(plain(values[i]), plain(partFromMain(part, main))))
    }
    // the main value changed: every file follows it (those with a value computed in the file excepted)
    function partsFollow(field) {
        const parts = partsOf(field)
        if (!parts.length || !ui.parts[field.id]) return
        const main = normalized(field, ui.values[field.id])
        ui.parts[field.id] = parts.map((part, i) => isComputed(ui.parts[field.id][i]) ? ui.parts[field.id][i] : partFromMain(part, main))
    }

    // ---- what changes

    function fieldWrites(field, value, files) {
        if (field.write) return field.write(value, files, ui.values)
        return (field.targets || []).map(([file, ...path]) => ({ file, path, value }))
    }

    // a public key as PEM (the base64 Keycloak shows gets its header), as lib/checks.pem
    function pem(key) {
        const text = String(key || "").trim()
        if (!text || text.includes("-----BEGIN")) return text
        return `-----BEGIN PUBLIC KEY-----\n${text.replace(/\s+/g, "").match(/.{1,64}/g).join("\n")}\n-----END PUBLIC KEY-----`
    }

    function normalized(field, value) {
        if (field.type == "pem") return pem(value)
        if (field.type == "number") return value === "" || value === null || value === undefined ? undefined : Number(value)
        if (field.type == "list") return Array.isArray(value) ? value : String(value || "").split(",").map(s => s.trim()).filter(Boolean)
        return value
    }

    const visible = (field, values = ui.values) => !field.when || field.when(values)

    // The changes: { sc: [{ path, value }], qe, fe }, only those that differ from the files
    function changes() {
        const files = api(ui.server)
        const out = { sc: [], qe: [], fe: [] }
        const touched = new Set(allFields().filter(f => !same(ui.values[f.id], ui.original[f.id])).map(f => f.id))
        // the Keycloak addresses of the frontend follow the url and the realm
        if (touched.has("idmHost") || touched.has("authRealm")) touched.add("feKeycloak")
        for (const field of allFields()) {
            const parts = partsOf(field)
            if (parts.length && ui.parts[field.id]) {
                // file by file: only the files whose value changed
                if (!visible(field)) continue
                parts.forEach((part, i) => {
                    const value = normalized(partField(field, part, i), ui.parts[field.id][i])
                    if (isComputed(value) || same(value, ui.partsOriginal[field.id][i])) return
                    for (const file of part.files)
                        for (const write of partWrites(part, value)) {
                            if (write.value === undefined || same(files.get(file, ...write.path), write.value)) continue
                            if (!out[file].some(c => same(c.path, write.path))) out[file].push({ path: write.path, value: write.value })
                        }
                })
                continue
            }
            if (!touched.has(field.id) || !visible(field)) continue
            if (ui.computed[field.id] !== undefined && !ui.replaced[field.id]) continue
            const value = normalized(field, ui.values[field.id])
            if (value === undefined && field.type == "number") continue
            for (const write of fieldWrites(field, value, files)) {
                const list = out[write.file]
                // { file, path, remove: true }: the key removed from the file, when it is there
                if (write.remove) {
                    if (files.get(write.file, ...write.path) !== undefined && !list.some(c => same(c.path, write.path))) list.push({ path: write.path, remove: true })
                    continue
                }
                if (write.value === undefined || same(files.get(write.file, ...write.path), write.value)) continue
                if (!list.some(c => same(c.path, write.path))) list.push({ path: write.path, value: write.value })
            }
        }
        return out
    }

    // the changes, one per file and path (sc and qe are one file when the configuration is shared)
    function changeCount() {
        const all = changes()
        const shared = ui.server.layout == "shared"
        const qe = shared ? all.qe.filter(c => !all.sc.some(s => same(s.path, c.path))) : all.qe
        return all.sc.length + qe.length + all.fe.length
    }

    function problems() {
        const list = []
        for (const field of allFields()) {
            if (!visible(field)) continue
            const value = ui.values[field.id]
            if (field.type == "url" && value && !/^https?:\/\//i.test(value)) list.push([field, t("invalidUrl")])
            if (field.type == "entries")
                (value || []).forEach((entry, index) => {
                    if (isComputed(entry)) return
                    for (const f of field.entry)
                        if (f.required && f.path && (!f.when || f.when(entry)) && (getPath(entry, f.path) === undefined || getPath(entry, f.path) === ""))
                            list.push([field, `${tr(field.label)} ${index + 1}: ${tr(f.label)} — ${t("required")}`])
                })
        }
        for (const [key, message] of Object.entries(ui.errors)) if (message) list.push([{ id: key, label: key }, message])
        return list
    }

    // ---- entries (APIs, tables...)

    function getPath(object, path) {
        return path.reduce((value, key) => value === null || value === undefined ? undefined : value[key], object)
    }
    function setPath(object, path, value) {
        let current = object
        for (const key of path.slice(0, -1)) {
            if (current[key] === null || typeof current[key] != "object" || Array.isArray(current[key])) current[key] = {}
            current = current[key]
        }
        if (value === undefined || value === "") delete current[path[path.length - 1]]
        else current[path[path.length - 1]] = value
    }
    function entryValue(f, entry) {
        if (f.read) return f.read(entry)
        const value = getPath(entry, f.path)
        if (f.type == "list") return Array.isArray(value) ? value.join(", ") : value ?? ""
        if (f.type == "json") return value === undefined ? "" : JSON.stringify(value, null, 2)
        return value
    }
    function setEntryValue(f, entry, raw) {
        if (f.write) return Object.assign(entry, f.write(raw, entry))
        let value = raw
        if (f.type == "number") value = raw === "" ? undefined : Number(raw)
        if (f.type == "list") value = String(raw).split(",").map(s => s.trim()).filter(Boolean)
        if (f.type == "checkbox") value = raw ? true : undefined
        setPath(entry, f.path, value)
        // empty objects left by the removed values: gone
        for (let i = f.path.length - 1; i > 0; i--) {
            const parent = getPath(entry, f.path.slice(0, i))
            if (parent && typeof parent == "object" && !Array.isArray(parent) && !Object.keys(parent).length) setPath(entry, f.path.slice(0, i), undefined)
        }
    }

    // ---- rendering

    function input(field, value, onChange, key = field.id) {
        const id = "f_" + key
        if (field.type == "checkbox")
            return el("label", { class: "check", for: id }, el("input", { type: "checkbox", id, checked: !!value, onchange: e => onChange(e.target.checked) }), el("span", {}, tr(field.label)))
        if (field.type == "select") {
            const options = field.options
            const index = Math.max(0, options.findIndex(o => same(o.value, value)))
            return el("select", { id, onchange: e => onChange(options[Number(e.target.value)].value) },
                options.map((o, i) => el("option", { value: i, selected: i == index }, tr(o.label))))
        }
        if (field.type == "pem")
            return el("textarea", { id, spellcheck: "false", rows: 6, class: "mono", oninput: e => onChange(e.target.value, true) }, value ?? "")
        if (field.type == "json") {
            const area = el("textarea", { id, spellcheck: "false", oninput: e => {
                const text = e.target.value
                try {
                    const parsed = text.trim() ? JSON.parse(text) : undefined
                    delete ui.errors[key]
                    area.nextSibling?.classList?.contains("error-text") && area.nextSibling.remove()
                    onChange(parsed, true)
                }
                catch {
                    ui.errors[key] = `${tr(field.label)}: ${t("invalidJson")}`
                    if (!area.nextSibling?.classList?.contains("error-text")) area.after(el("div", { class: "error-text" }, t("invalidJson")))
                }
            } })
            area.value = typeof value == "string" ? value : value === undefined ? "" : JSON.stringify(value, null, 2)
            return area
        }
        const type = field.type == "password" ? "password" : field.type == "number" ? "number" : field.type == "url" ? "url" : "text"
        const box = el("input", { type, id, value: Array.isArray(value) ? value.join(", ") : value ?? "", autocomplete: "off", spellcheck: "false", step: field.type == "number" ? "any" : undefined,
            oninput: e => onChange(e.target.value, true) })
        if (field.type != "password" && !field.generate) return box
        const extra = []
        if (field.type == "password")
            extra.push(el("button", { type: "button", class: "btn small", onclick: e => { box.type = box.type == "password" ? "text" : "password"; e.target.textContent = box.type == "password" ? t("show") : t("hide") } }, t("show")))
        if (field.generate)
            extra.push(el("button", { type: "button", class: "btn small", onclick: () => {
                const bytes = crypto.getRandomValues(new Uint8Array(24))
                box.value = Array.from(bytes, b => b.toString(16).padStart(2, "0")).join("")
                onChange(box.value)
            } }, t("generate")))
        return el("div", { class: "inline" }, box, ...extra)
    }

    // "Per file": the value of each file the field writes, each one editable; open by itself when they differ
    function partsBlock(field) {
        const parts = partsOf(field)
        if (!parts.length || !ui.parts[field.id]) return null
        const open = !!ui.partsOpen[field.id]
        const differ = partsDiffer(field)
        const toggle = el("button", { type: "button", class: "btn small link", "aria-expanded": String(open), onclick: () => { ui.partsOpen[field.id] = !open; render() } },
            `${open ? "▾" : "▸"} ${t("perFile")} (${parts.length})`)
        const boxes = open ? parts.map((part, i) => {
            const value = ui.parts[field.id][i]
            const where = [...new Set(part.files.map(file => ui.server.files[file]?.target).filter(Boolean))].join(", ")
            const label = `${part.files.map(file => t("services")[file]).join(" + ")}${where ? " — " + where : ""}`
            const sub = partField(field, part, i)
            const control = isComputed(value)
                ? el("div", { class: "computed" }, el("code", {}, value.$computed), el("span", { class: "muted" }, t("partComputed")))
                : input(sub, value, (v, typing) => {
                    ui.parts[field.id][i] = sub.type == "checkbox" ? !!v : v
                    if (typing) updateNav()
                    else render()
                }, sub.id)
            return el("div", { class: "part" }, el("label", { class: "title", for: "f_" + sub.id }, label), control)
        }) : []
        return el("div", { class: "parts" },
            el("div", {}, toggle),
            differ ? el("div", { class: "result bad" }, t("partsDiffer"),
                el("div", {}, el("button", { type: "button", class: "btn small", onclick: () => { partsFollow(field); render() } }, t("alignAll")))) : null,
            boxes)
    }

    function fieldBlock(field) {
        if (field.type == "hidden") return null
        if (ui.computed[field.id] !== undefined && !ui.replaced[field.id])
            return el("div", { class: "field" },
                el("label", { class: "title" }, tr(field.label)),
                el("div", { class: "computed" }, el("span", {}, t("computed")), el("code", {}, ui.computed[field.id]),
                    el("button", { type: "button", class: "btn small", onclick: () => { ui.replaced[field.id] = true; render() } }, t("replace"))))
        if (field.type == "entries") return entriesBlock(field)
        const onChange = (value, typing) => {
            ui.values[field.id] = field.type == "list" ? String(value).split(",").map(s => s.trim()).filter(Boolean) : value
            partsFollow(field)
            if (!typing) render()
            else updateNav()
        }
        if (field.type == "multi") {
            // options: values, or { value, label } (the label shown, translated)
            const options = (typeof field.options == "function" ? field.options(ui.values) : field.options)
                .map(option => option && typeof option == "object" ? option : { value: option, label: option })
            const values = options.map(option => option.value)
            const current = ui.values[field.id] || []
            return el("div", { class: "field" }, el("div", { class: "title" }, el("strong", {}, tr(field.label))),
                el("div", { class: "multi" }, options.map(option => el("label", { class: "check" },
                    el("input", { type: "checkbox", checked: current.includes(option.value), onchange: e => {
                        const set = new Set(ui.values[field.id] || [])
                        e.target.checked ? set.add(option.value) : set.delete(option.value)
                        ui.values[field.id] = values.filter(o => set.has(o)).concat([...set].filter(o => !values.includes(o)))
                        render()
                    } }), el("span", {}, tr(option.label))))),
                field.help && el("div", { class: "help" }, tr(field.help)))
        }
        const control = input(field, ui.values[field.id], onChange)
        const fetched = ui.fetching[field.id]
        const fetchButton = field.fetch ? el("button", { type: "button", class: "btn small", disabled: fetched == "wait", onclick: async () => {
            ui.fetching[field.id] = "wait"; render()
            try {
                const response = await fetch("/api/check", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ kind: field.fetch.kind, params: field.fetch.params(normalizedValues()) }) })
                const answer = await response.json()
                if (answer.ok && answer.value) ui.values[field.id] = answer.value
                ui.fetching[field.id] = answer
            }
            catch (error) {
                ui.fetching[field.id] = { ok: false, message: error.message }
            }
            render()
        } }, fetched == "wait" ? t("fetching") : t("fetchKey")) : null
        return el("div", { class: "field" },
            field.type == "checkbox" ? null : el("label", { class: "title", for: "f_" + field.id }, tr(field.label)),
            control,
            fetchButton ? el("div", {}, fetchButton) : null,
            fetched && fetched != "wait" ? resultBox(fetched) : null,
            field.help && el("div", { class: "help" }, tr(field.help)),
            partsBlock(field),
            ui.computed[field.id] !== undefined ? el("button", { type: "button", class: "btn small", onclick: () => { ui.replaced[field.id] = false; ui.values[field.id] = ui.original[field.id]; render() } }, t("keep")) : null)
    }

    // ---- the drivers not installed with the suite (Snowflake, BigQuery)

    const SERVICES = { sc: "Source-Connector", qe: "Query-Engine" }
    const fillText = (text, params) => text.replace(/\{(\w+)\}/g, (all, name) => params[name] ?? all)

    function driverBlock(client) {
        const status = ui.drivers?.[client]
        if (!status) return null
        const pkg = status.package
        const services = Object.keys(SERVICES).filter(key => status[key] !== undefined)
        const where = keys => keys.map(key => SERVICES[key]).join(", ")
        const done = services.filter(key => status[key]), missing = services.filter(key => !status[key])
        const installing = ui.installing[client]
        const failed = installing && installing != "wait" ? Object.entries(installing.results || {}).filter(([, r]) => !r.ok) : []
        return el("div", { class: "field wide driver" },
            missing.length ? el("div", {}, fillText(t("driverMissing"), { pkg })) : null,
            done.length ? el("div", {}, "✓ " + fillText(t("driverInstalled"), { pkg, where: where(done) })) : null,
            done.length && missing.length ? el("div", {}, fillText(t("driverPartly"), { where: where(missing) })) : null,
            installing && installing != "wait" && !failed.length && !installing.error ? el("div", {}, t("driverDone")) : null,
            installing?.error || failed.length ? el("div", { class: "result bad" }, "✗ " + t("driverFailed"),
                installing.error ? el("div", {}, installing.error) : null,
                failed.map(([key, r]) => el("pre", {}, `${SERVICES[key]}:\n${r.output || ""}`))) : null,
            missing.length ? el("button", { type: "button", class: "btn small", disabled: installing == "wait", onclick: async () => {
                ui.installing[client] = "wait"; render()
                try {
                    const response = await fetch("/api/drivers", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ client }) })
                    const answer = await response.json()
                    ui.installing[client] = response.ok ? answer : { error: answer.error || response.statusText }
                    ui.drivers = await (await fetch("/api/drivers")).json()
                }
                catch (error) {
                    ui.installing[client] = { error: error.message }
                }
                render()
            } }, installing == "wait" ? t("driverInstalling") : t("driverInstall")) : null,
            el("div", { class: "help" }, fillText(t("driverDocker"), { pkg })))
    }

    function entriesBlock(field) {
        const list = ui.values[field.id] || []
        const cards = list.map((entry, index) => {
            if (isComputed(entry))
                return el("div", { class: "computed" }, t("entryComputed"), el("code", {}, entry.$computed.slice(0, 80)))
            const body = el("div", { class: "body" })
            const fill = () => {
                body.replaceChildren(el("div", { class: "grid2" }, field.entry.filter(f => !f.when || f.when(entry)).map(f => {
                    if (f.type == "driver") return driverBlock(entry.client)
                    const key = `${field.id}_${index}_${f.id}`
                    const control = input(f, entryValue(f, entry), (value, typing) => {
                        setEntryValue(f, entry, value)
                        if (typing) { updateNav(); summary.firstChild.textContent = field.title(entry) || t("entryNew") }
                        else fill()
                    }, key)
                    return el("div", { class: "field" },
                        f.type == "checkbox" ? null : el("label", { class: "title", for: "f_" + key }, tr(f.label) + (f.required ? " *" : "")),
                        control, f.help && el("div", { class: "help" }, tr(f.help)))
                })),
                el("button", { type: "button", class: "btn small danger", onclick: () => { list.splice(index, 1); ui.open.clear(); render() } }, t("remove")))
            }
            const summary = el("summary", {}, el("span", {}, field.title(entry) || t("entryNew")))
            fill()
            // open: a new entry, or one the user opened (it stays open when the page is drawn again)
            const openKey = `${field.id}_${index}`
            const details = el("details", { class: "entry", open: !field.title(entry) || ui.open.has(openKey) }, summary, body)
            details.addEventListener("toggle", () => details.open ? ui.open.add(openKey) : ui.open.delete(openKey))
            return details
        })
        return el("div", { class: "field" },
            el("div", { class: "card-head" }, el("h2", {}, tr(field.label)),
                el("button", { type: "button", class: "btn small", onclick: () => { list.push(field.newEntry ? field.newEntry() : {}); ui.values[field.id] = list; render() } }, "+ " + tr(field.add))),
            cards)
    }

    function checkButton(group) {
        const key = tr(group.group)
        const result = ui.checks[key]
        const button = el("button", { type: "button", class: "btn small", disabled: result == "wait", onclick: async () => {
            ui.checks[key] = "wait"; render()
            try {
                const response = await fetch("/api/check", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ kind: group.check.kind, params: group.check.params(normalizedValues()) }) })
                ui.checks[key] = await response.json()
            }
            catch (error) {
                ui.checks[key] = { ok: false, message: error.message }
            }
            render()
        } }, result == "wait" ? t("testing") : t("test"))
        return { button, result }
    }

    const normalizedValues = () => Object.fromEntries(allFields().map(f => [f.id, normalized(f, ui.values[f.id])]))

    // the fields of a step in cards: a group starts a card (with its Test button)
    function stepCards(step) {
        const cards = []
        let current = { head: null, fields: [], check: null, advanced: false }
        const flush = () => { if (current.fields.length || current.head) cards.push(current) }
        for (const field of step.fields) {
            if (field.group) {
                flush()
                current = { head: tr(field.group), fields: [], check: field.check ? checkButton(field) : null, advanced: !!field.advanced }
                continue
            }
            if (field.advanced && !ui.advanced) continue
            if (!visible(field)) continue
            const block = fieldBlock(field)
            if (block) current.fields.push(block)
            // a field with its own check (MongoDB): its button under it
            if (field.check) {
                const { button, result } = checkButton({ group: field.label, check: field.check })
                current.fields.push(el("div", { class: "field" }, button, resultBox(result)))
            }
        }
        flush()
        return cards.filter(card => !(card.advanced && !ui.advanced) && card.fields.length).map(card => el("section", { class: "card" },
            card.head ? el("div", { class: "card-head" }, el("h2", {}, card.head), card.check?.button) : null,
            card.fields, card.check ? resultBox(card.check.result) : null))
    }

    // ---- the search among the settings, as in the settings of VS Code: every field of every step (the advanced ones
    // too), by its label, help, group, id and the keys it writes in the files (the fields of the entries too)

    const fold = text => String(text ?? "").normalize("NFD").replace(/[\u0300-\u036f]/g, "").toLowerCase()
    const textsOf = item => item && typeof item == "object" ? [item.it, item.en] : [item]
    function haystack(field, group) {
        const texts = [field.id, ...textsOf(field.label), ...textsOf(field.help), ...textsOf(group)]
        for (const [, ...path] of field.keys || field.targets || []) texts.push(path.join("."))
        for (const part of field.parts || []) texts.push(part.key)
        for (const option of Array.isArray(field.options) ? field.options : []) texts.push(...textsOf(option.label ?? option))
        for (const f of field.entry || []) texts.push(f.id, ...textsOf(f.label), ...textsOf(f.help), (f.path || []).join("."))
        return fold(texts.filter(text => text !== undefined && text !== null && text !== "").join("\n"))
    }
    let searchIndex = null
    function searchResults(query) {
        if (!searchIndex) {
            searchIndex = []
            STEPS.forEach((step, stepIndex) => {
                let group = null
                for (const field of step.fields) {
                    if (field.group) { group = field.group; continue }
                    if (field.type != "hidden") searchIndex.push({ field, stepIndex, group, text: haystack(field, group) })
                }
            })
        }
        const terms = fold(query).split(/\s+/).filter(Boolean)
        return terms.length ? searchIndex.filter(item => terms.every(term => item.text.includes(term))) : []
    }

    function searchView() {
        const results = searchResults(ui.query)
        const active = results.filter(r => visible(r.field)), inactive = results.filter(r => !visible(r.field))
        const steps = [...new Set(active.map(r => r.stepIndex))]
        const cards = steps.map(stepIndex => el("section", { class: "card" },
            el("div", { class: "card-head" }, el("h2", {}, tr(STEPS[stepIndex].title)),
                el("button", { type: "button", class: "btn small", onclick: () => go(stepIndex) }, t("goToStep") + " →")),
            active.filter(r => r.stepIndex == stepIndex).map(r => {
                const block = fieldBlock(r.field)
                if (!block) return null
                return el("div", { class: "found" },
                    r.group || r.field.advanced ? el("div", { class: "crumb" }, r.group ? tr(r.group) : null, r.field.advanced ? el("span", { class: "badge" }, t("advancedBadge")) : null) : null,
                    block)
            })))
        return [
            !results.length ? el("section", { class: "card" }, el("p", {}, t("searchNone"))) : null,
            cards,
            inactive.length ? el("div", { class: "note" }, el("div", {}, t("searchHidden")),
                el("ul", {}, inactive.map(r => el("li", {}, el("button", { type: "button", class: "btn small link", onclick: () => go(r.stepIndex) }, `${tr(STEPS[r.stepIndex].title)} › ${tr(r.field.label)}`))))) : null
        ]
    }

    function setQuery(query) {
        ui.query = query
        const box = document.getElementById("search")
        if (box && box.value != query) box.value = query
        render()
    }

    // what the usual errors of the Test buttons mean
    const HINTS = {
        it: [
            [/ECONNREFUSED/, "Nessun servizio risponde a quell'indirizzo e porta: è avviato? la porta è giusta?"],
            [/ENOTFOUND|EAI_AGAIN/, "Il nome dell'host non esiste: controlla di averlo scritto bene."],
            [/timeout|ETIMEDOUT/i, "Nessuna risposta: un firewall, o l'host non è raggiungibile da questo computer."],
            [/Authentication failed|password authentication failed|InvalidAccessKeyId|SignatureDoesNotMatch|login fails|invalid_grant/i, "Utente, password o chiavi non sono giusti."],
            [/does not exist|unknown database/i, "Il database indicato non esiste."],
            [/realm/i, "Controlla l'indirizzo di Keycloak (con o senza /auth) e il nome del realm."],
            [/the port answers/, "Il servizio risponde. L'accesso non è stato provato: fai npm install nel Source-Connector per provarlo davvero.", true]
        ],
        en: [
            [/ECONNREFUSED/, "No service answers at that address and port: is it running? is the port right?"],
            [/ENOTFOUND|EAI_AGAIN/, "The host name does not exist: check how you wrote it."],
            [/timeout|ETIMEDOUT/i, "No answer: a firewall, or the host cannot be reached from this computer."],
            [/Authentication failed|password authentication failed|InvalidAccessKeyId|SignatureDoesNotMatch|login fails|invalid_grant/i, "User, password or keys are not right."],
            [/does not exist|unknown database/i, "That database does not exist."],
            [/realm/i, "Check the Keycloak address (with or without /auth) and the realm name."],
            [/the port answers/, "The service answers. The login was not tried: run npm install in the Source-Connector to really try it.", true]
        ]
    }
    // the hints explain the errors; on a result that went well only those marked for it (third element)
    const hintOf = (message, ok) => (HINTS[ui.lang].find(([pattern, , onOk]) => pattern.test(message) && (!ok || onOk)) || [])[1]

    function resultBox(result) {
        if (!result) return null
        if (result == "wait") return el("div", { class: "result wait" }, t("testing"))
        const hint = hintOf(`${result.message} ${result.detail || ""}`, result.ok)
        return el("div", { class: "result " + (result.ok ? "ok" : "bad") }, (result.ok ? "✓ " : "✗ ") + result.message,
            result.detail ? el("div", { class: "muted" }, result.detail) : null,
            hint ? el("div", {}, hint) : null)
    }

    function welcome() {
        const files = ui.server.files
        const rows = Object.values(files).map(f => el("tr", {},
            el("td", {}, f.name),
            el("td", {}, el("code", {}, f.target)),
            el("td", {}, !f.editable ? el("span", { class: "badge bad" }, `${t("notEditable")}: ${f.reason || ""}`)
                : f.via ? el("span", { class: "badge" }, `${t("via")} ${f.target}`)
                    : f.exists ? el("span", { class: "badge ok" }, t("exists")) : el("span", { class: "badge" }, t("created")))))
        return [
            ui.server.layout == "shared" ? el("div", { class: "note" }, t("shared")) : null,
            el("section", { class: "card" }, el("div", { class: "card-head" }, el("h2", {}, t("files"))),
                el("table", {}, el("thead", {}, el("tr", {}, el("th", {}, ""), el("th", {}, t("file")), el("th", {}, t("status")))), el("tbody", {}, rows))),
            el("section", { class: "card" }, el("div", { class: "card-head" }, el("h2", {}, t("tips"))), el("p", { class: "muted" }, t("tipsText")))
        ]
    }

    const NAMES = { sc: "Source-Connector", qe: "Query-Engine", fe: "Frontend" }
    function shown(path, value) {
        if (value === null || typeof value != "object") {
            if (SECRET_KEY.test(path[path.length - 1]) || path.some(p => /^(mongo)$/i.test(p)) && /@/.test(String(value)))
                return value ? `${t("masked")} (${t("changed")})` : t("unset")
            return value === "" ? t("unset") : JSON.stringify(value)
        }
        const masked = JSON.stringify(value, (key, v) => SECRET_KEY.test(key) && typeof v == "string" && v ? t("masked") : v, 2)
        return el("pre", {}, masked)
    }

    function summaryStep() {
        if (ui.saved) return savedView()
        const all = changes()
        const shared = ui.server.layout == "shared"
        const groups = shared ? [["sc", [...all.sc, ...all.qe.filter(c => !all.sc.some(s => same(s.path, c.path)))]], ["fe", all.fe]] : Object.entries(all)
        const blocks = groups.filter(([, list]) => list.length).map(([file, list]) => el("section", { class: "card changes" },
            el("div", { class: "card-head" }, el("h2", {}, shared && file == "sc" ? "Source-Connector + Query-Engine" : NAMES[file]), el("code", { class: "muted" }, ui.server.files[file].target)),
            el("table", {}, el("tbody", {}, list.map(c => el("tr", {}, el("td", {}, el("code", {}, c.path.join("."))), el("td", {}, c.remove ? el("em", { class: "muted" }, t("removedKey")) : shown(c.path, c.value))))))))
        const issues = problems()
        return [
            issues.length ? el("div", { class: "note" }, issues.map(([, message]) => el("div", {}, "⚠ " + message))) : null,
            blocks.length ? blocks : el("section", { class: "card" }, el("p", {}, t("noChanges"))),
            ui.saveError ? el("div", { class: "result bad" }, `${t("saveError")}: ${ui.saveError}`) : null
        ]
    }

    function savedView() {
        const frontend = ui.values.dashboardBaseURL
        return [
            el("section", { class: "card" }, el("div", { class: "card-head" }, el("h2", {}, "✓ " + t("savedTitle"))),
                el("table", {}, el("tbody", {}, ui.saved.written.map(w => el("tr", {}, el("td", {}, el("code", {}, w.file)),
                    el("td", { class: "muted" }, w.created ? t("newFile") : `${t("backup")}: ${w.backup}`)))))),
            el("section", { class: "card" }, el("div", { class: "card-head" }, el("h2", {}, t("nextSteps"))), el("p", {}, t("nextStepsText")),
                el("div", { class: "inline" },
                    frontend ? el("a", { class: "btn primary", href: frontend, target: "_blank", rel: "noopener" }, t("openFrontend")) : null,
                    el("button", { type: "button", class: "btn", onclick: quit }, t("close"))))
        ]
    }

    async function save() {
        ui.saveError = null
        const button = document.getElementById("save")
        if (button) { button.disabled = true; button.textContent = t("saving") }
        try {
            const response = await fetch("/api/save", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ changes: changes() }) })
            const answer = await response.json()
            if (!response.ok) throw new Error(answer.error || response.statusText)
            ui.saved = answer
            const state = await (await fetch("/api/state")).json()
            const values = ui.values
            load(state)
            ui.values = { ...ui.values, dashboardBaseURL: values.dashboardBaseURL }
        }
        catch (error) {
            ui.saveError = error.message
        }
        render()
    }

    async function quit() {
        await fetch("/api/quit", { method: "POST" }).catch(() => { })
        document.getElementById("main").replaceChildren(el("section", { class: "card" }, el("p", {}, t("closed"))))
        document.querySelector(".nav")?.remove()
    }

    function updateNav() {
        const count = changeCount()
        const status = document.getElementById("changes")
        if (status) status.textContent = count ? `${t("unsaved")}: ${count}` : ""
    }

    function render() {
        document.documentElement.lang = ui.lang
        document.getElementById("subtitle").textContent = t("subtitle")
        document.title = `Query Engine Suite — ${t("subtitle")}`
        for (const button of document.querySelectorAll("[data-lang]")) button.setAttribute("aria-pressed", button.dataset.lang == ui.lang)
        const box = document.getElementById("search")
        if (box) { box.placeholder = t("search"); box.setAttribute("aria-label", t("search")) }
        const step = STEPS[ui.step]
        const searching = ui.query.trim() != ""
        // while searching: how many settings each step has among the results
        const found = searching ? searchResults(ui.query).filter(r => visible(r.field)).reduce((counts, r) => (counts[r.stepIndex] = (counts[r.stepIndex] || 0) + 1, counts), {}) : {}
        document.getElementById("steps").replaceChildren(...STEPS.map((s, i) => el("button", { type: "button", "aria-current": i == ui.step && !searching ? "step" : undefined, class: searching && !found[i] ? "dim" : undefined, onclick: () => go(i) },
            el("span", { class: "num" }, i + 1), el("span", { class: "label" }, tr(s.title)), found[i] ? el("span", { class: "count" }, found[i]) : null)))
        if (searching) {
            document.getElementById("main").replaceChildren(...[
                el("div", { class: "card-head" }, el("h1", {}, t("searchTitle")), el("button", { type: "button", class: "btn small", onclick: () => setQuery("") }, t("clearSearch"))),
                el("p", { class: "intro" }, t("searchHint")),
                ...[searchView()].flat(3)].filter(Boolean))
        }
        else {
            const content = step.id == "welcome" ? welcome() : step.id == "summary" ? summaryStep() : stepCards(step)
            const hasAdvanced = step.fields.some(f => f.advanced)
            document.getElementById("main").replaceChildren(...[
                el("h1", {}, tr(step.title)), step.id == "summary" && ui.saved ? null : el("p", { class: "intro" }, tr(step.intro)),
                hasAdvanced ? el("label", { class: "check", style: "margin-bottom:16px" }, el("input", { type: "checkbox", checked: ui.advanced, onchange: e => { ui.advanced = e.target.checked; render() } }), el("span", {}, t("advanced"))) : null,
                ...[content].flat(3)].filter(Boolean))
        }
        let nav = document.querySelector(".nav")
        if (!nav) { nav = el("div", { class: "nav" }); document.body.append(nav) }
        const last = ui.step == STEPS.length - 1
        nav.replaceChildren(el("div", { class: "nav-inner" },
            el("button", { type: "button", class: "btn", disabled: ui.step == 0, onclick: () => go(ui.step - 1) }, "← " + t("back")),
            el("span", { id: "changes", class: "muted" }),
            last ? (ui.saved ? el("span") : el("button", { type: "button", id: "save", class: "btn primary", disabled: !changeCount() || problems().length > 0, onclick: save }, t("save")))
                : el("button", { type: "button", class: "btn primary", onclick: () => go(ui.step + 1) }, (ui.step == 0 ? t("welcomeStart") : t("next")) + " →")))
        updateNav()
        renderAssistant()
    }

    // ---- the AI assistant: a request in words -> changes proposed by the LLM (POST /api/assistant), applied by choice

    const aiSettings = () => ({ provider: ui.values.aiProvider || "", url: ui.values.aiUrl || "", model: ui.values.aiModel || "",
        apiKey: ui.values.aiApiKey || "", timeout: ui.values.aiTimeout ? Number(ui.values.aiTimeout) * 1000 : undefined })
    const aiReady = () => !!ui.values.aiProvider && !!ui.values.aiModel
    const plainOption = option => ({ value: option.value === undefined ? null : option.value, label: tr(option.label) })

    // The fields as the LLM sees them: id, label, type, options, help, step; for the entries their sub-fields, with the
    // kinds of entry they apply to (e.g. only for client: hana)
    function catalog() {
        const list = []
        STEPS.forEach(step => {
            let group = null
            for (const field of step.fields) {
                if (field.group) { group = tr(field.group); continue }
                if (!field.id || ["hidden", "driver"].includes(field.type)) continue
                const options = typeof field.options == "function" ? field.options(ui.values) : field.options
                const item = { id: field.id, type: field.type, label: tr(field.label), step: tr(step.title), group, help: tr(field.help),
                    active: visible(field), computed: !!ui.computed[field.id] && !ui.replaced[field.id], advanced: !!field.advanced }
                if (options) item.options = options.map(option => option && typeof option == "object" ? plainOption(option) : { value: option })
                if (field.type == "entries") {
                    const kind = field.entry.find(f => f.type == "select" && f.path)
                    const kinds = kind ? kind.options.map(o => o.value) : []
                    item.entry = field.entry.filter(f => f.path && f.type != "driver").map(f => {
                        const sub = { path: f.path.join("."), type: f.type, label: tr(f.label), help: tr(f.help), required: !!f.required }
                        if (f.options) sub.options = f.options.map(plainOption)
                        if (f.when && kind) {
                            const fits = kinds.filter(value => { try { return f.when(setPathCopy(kind.path, value)) } catch { return false } })
                            // the shorter list: those it applies to, or those it does not
                            const others = kinds.filter(value => !fits.includes(value))
                            if (fits.length && others.length) {
                                if (fits.length <= others.length) sub.only = `${kind.path.join(".")}: ${fits.join(", ")}`
                                else sub.except = `${kind.path.join(".")}: ${others.join(", ")}`
                            }
                        }
                        return sub
                    })
                }
                list.push(item)
            }
        })
        return list
    }
    function setPathCopy(path, value) { const object = {}; setPath(object, path, value); return object }

    async function askAssistant() {
        const a = ui.assistant
        const text = a.draft.trim()
        if (!text || a.busy) return
        a.messages.push({ role: "user", content: text })
        a.draft = ""; a.busy = true; a.error = null; a.applied = false
        renderAssistant()
        const fields = catalog()
        try {
            const res = await fetch("/api/assistant", { method: "POST", headers: { "Content-Type": "application/json" },
                body: JSON.stringify({ ai: aiSettings(), catalog: fields, values: Object.fromEntries(fields.map(f => [f.id, ui.values[f.id]])), messages: a.messages, lang: ui.lang }) })
            const answer = await res.json()
            if (!res.ok) throw new Error(answer.error || `HTTP ${res.status}`)
            a.proposals = (answer.changes || []).map(change => ({ ...change, selected: true }))
            a.dropped = answer.dropped || []
            a.messages.push({ role: "assistant", content: JSON.stringify({ reply: answer.reply, changes: answer.changes }), reply: answer.reply || "" })
        }
        catch (error) {
            a.error = error.message
            a.messages.pop()
            a.draft = text
        }
        a.busy = false
        renderAssistant()
    }

    function mergeInto(target, part) {
        for (const [key, value] of Object.entries(part)) {
            if (value && typeof value == "object" && !Array.isArray(value) && target[key] && typeof target[key] == "object" && !Array.isArray(target[key])) mergeInto(target[key], value)
            else target[key] = clone(value)
        }
    }

    function applyProposals() {
        const a = ui.assistant
        const fields = new Map(allFields().map(f => [f.id, f]))
        for (const change of a.proposals.filter(c => c.selected)) {
            const field = fields.get(change.field)
            if (!field) continue
            if ("value" in change) {
                let value = change.value
                if (field.type == "select") {
                    const options = typeof field.options == "function" ? field.options(ui.values) : field.options
                    const option = options.find(o => same(o.value === undefined ? null : o.value, value))
                    if (!option) continue
                    value = option.value
                }
                ui.values[field.id] = clone(value)
                if (ui.computed[field.id]) ui.replaced[field.id] = true
            }
            else if (change.add) {
                const list = Array.isArray(ui.values[field.id]) ? ui.values[field.id] : (ui.values[field.id] = [])
                list.push(clone(change.add))
                ui.open.add(`${field.id}_${list.length - 1}`)
            }
            else if (change.set) {
                const entry = (ui.values[field.id] || [])[change.index]
                if (!entry || isComputed(entry)) continue
                mergeInto(entry, change.set)
                ui.open.add(`${field.id}_${change.index}`)
            }
        }
        a.proposals = []; a.dropped = []; a.applied = true
        render()
    }

    // a long label without its parenthesis (e.g. the list of the databases)
    const shortLabel = label => label.length > 60 ? label.replace(/\s*\(.*\)\s*$/, "") : label
    const masked = value => JSON.stringify(value === undefined ? null : value, (key, v) => key && SECRET_KEY.test(key) && typeof v == "string" && v ? t("masked") : v)
    function proposalView(change, index) {
        const field = allFields().find(f => f.id == change.field)
        let what
        if ("value" in change) {
            const before = ui.values[change.field]
            const label = v => {
                if (field?.type == "select") {
                    const options = typeof field.options == "function" ? field.options(ui.values) : field.options || []
                    const option = options.find(o => same(o.value === undefined ? null : o.value, v === undefined ? null : v))
                    if (option) return tr(option.label)
                }
                if (field?.type == "checkbox") return v ? t("yes") : t("no")
                return v === undefined || v === "" || v === null ? t("unset") : masked(v)
            }
            what = el("span", { class: "change" }, el("s", {}, label(before)), " → ", el("strong", {}, label(change.value)))
        }
        else what = el("div", {}, el("span", { class: "muted" }, change.add ? t("assistantNewEntry") : `${t("assistantEntry")} ${change.index + 1}`),
            el("pre", {}, JSON.stringify(change.add || change.set, (key, v) => key && SECRET_KEY.test(key) && typeof v == "string" && v ? t("masked") : v, 2)))
        return el("label", { class: "proposal" },
            el("input", { type: "checkbox", checked: change.selected, onchange: e => { change.selected = e.target.checked; renderAssistant() } }),
            el("div", {}, el("div", {}, el("strong", {}, shortLabel(change.label || change.field)), el("span", { class: "muted" }, ` — ${change.step || ""}`)), what,
                change.removed ? el("div", { class: "muted" }, t("assistantWithout").replace("{keys}", change.removed.join(", "))) : null))
    }

    function renderAssistant() {
        const a = ui.assistant
        const toggle = document.getElementById("assistant-toggle")
        if (toggle) { toggle.textContent = t("assistant"); toggle.setAttribute("aria-expanded", a.open) }
        let panel = document.getElementById("assistant")
        // on a wide screen the page makes room for the panel (style.css, body.with-assistant)
        document.body.classList.toggle("with-assistant", a.open)
        if (!a.open) { panel?.remove(); return }
        if (!panel) { panel = el("aside", { id: "assistant", class: "assistant", "aria-label": t("assistantTitle") }); document.body.append(panel) }
        panel.style.top = `${document.querySelector(".top")?.offsetHeight || 0}px`
        const head = el("div", { class: "assistant-head" }, el("h2", {}, t("assistantTitle")),
            a.messages.length ? el("button", { type: "button", class: "btn small", onclick: () => { Object.assign(a, { messages: [], proposals: [], dropped: [], error: null, applied: false }); renderAssistant() } }, t("assistantClear")) : null,
            el("button", { type: "button", class: "btn small", onclick: () => { a.open = false; renderAssistant() } }, "✕"))
        if (!ui.server) { panel.replaceChildren(head); return }
        if (!aiReady()) {
            const operations = STEPS.findIndex(s => s.id == "operations")
            panel.replaceChildren(head, el("p", {}, t("assistantOff")),
                el("button", { type: "button", class: "btn primary", onclick: () => { a.open = false; go(operations) } }, t("assistantSetUp")))
            return
        }
        const log = el("div", { class: "assistant-log" }, a.messages.map(m => el("div", { class: `bubble from-${m.role}` }, m.role == "user" ? m.content : (m.reply || ""))),
            a.busy ? el("div", { class: "bubble from-assistant muted" }, t("assistantThinking")) : null,
            a.error ? el("div", { class: "result bad" }, `${t("assistantError")}: ${a.error}`) : null)
        const proposals = a.proposals.length ? el("div", { class: "proposals" }, el("h3", {}, t("assistantChanges")), a.proposals.map(proposalView),
            el("button", { type: "button", class: "btn primary", disabled: !a.proposals.some(c => c.selected), onclick: applyProposals }, t("assistantApply")))
            : a.messages.length && !a.busy && !a.error && !a.applied ? el("p", { class: "muted" }, t("assistantNone")) : null
        const dropped = a.dropped.length ? el("details", { class: "muted" }, el("summary", {}, `${t("assistantDropped")}: ${a.dropped.length}`),
            el("ul", {}, a.dropped.map(d => el("li", {}, `${d.field}: ${d.reason}`)))) : null
        const box = el("textarea", { rows: 3, placeholder: t("assistantPlaceholder"), disabled: a.busy,
            oninput: e => { a.draft = e.target.value },
            onkeydown: e => { if (e.key == "Enter" && (e.ctrlKey || e.metaKey)) { e.preventDefault(); askAssistant() } } })
        box.value = a.draft
        panel.replaceChildren(head, el("p", { class: "muted small" }, t("assistantPrivacy")), log, proposals, dropped,
            a.applied ? el("div", { class: "result ok" }, t("assistantApplied")) : null,
            el("div", { class: "assistant-input" }, box, el("button", { type: "button", class: "btn primary", disabled: a.busy, onclick: askAssistant }, t("assistantSend"))))
        log.scrollTop = log.scrollHeight
    }

    function go(index) {
        if (ui.query) { ui.query = ""; const box = document.getElementById("search"); if (box) box.value = "" }
        ui.step = Math.max(0, Math.min(STEPS.length - 1, index))
        if (STEPS[ui.step].id != "summary") ui.saved = null
        render()
        window.scrollTo(0, 0)
        document.getElementById("main").focus()
    }

    for (const button of document.querySelectorAll("[data-lang]"))
        button.addEventListener("click", () => {
            ui.lang = button.dataset.lang
            try { localStorage.setItem("qe-setup-lang", ui.lang) } catch { }
            render()
        })
    document.getElementById("assistant-toggle")?.addEventListener("click", () => { ui.assistant.open = !ui.assistant.open; renderAssistant() })
    const searchBox = document.getElementById("search")
    if (searchBox) {
        searchBox.addEventListener("input", () => { if (ui.server) setQuery(searchBox.value) })
        searchBox.addEventListener("keydown", event => { if (event.key == "Escape") { setQuery(""); searchBox.blur() } })
    }
    // Ctrl+K (Cmd+K), or / outside the fields: to the search
    document.addEventListener("keydown", event => {
        const typing = /^(INPUT|TEXTAREA|SELECT)$/.test(document.activeElement?.tagName || "")
        if ((event.key == "k" || event.key == "K") && (event.ctrlKey || event.metaKey) || event.key == "/" && !typing) {
            event.preventDefault()
            searchBox?.focus()
            searchBox?.select()
        }
    })
    window.addEventListener("beforeunload", event => {
        if (ui.server && !ui.saved && changeCount()) { event.preventDefault(); event.returnValue = "" }
    })

    fetch("/api/state").then(r => r.json()).then(state => { load(state); render() })
        .catch(error => { document.getElementById("main").replaceChildren(el("div", { class: "result bad" }, `${t("loadError")}: ${error.message}`)) })
    fetch("/api/drivers").then(r => r.json()).then(status => { ui.drivers = status; if (ui.server) render() }).catch(() => { })
})()
