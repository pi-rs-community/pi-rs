// Pre-compiled into the cached djs base image (`BASE_WITH_SHIM`) once per process.
// Builtins are frozen natively by djs (`VmOptions::frozen_builtins = true`), and
// deterministic clock, timezone (UTC), PRNG seed, and WeakRef behavior are controlled
// natively by the Rust host on `djs_core::vm::Vm`.
(function () {
	"use strict";

	const callTool = globalThis.__pi_call_tool;
	const callGlobal = globalThis.__pi_call_global;
	const hostOutput = globalThis.__pi_output;
	const hostStore = globalThis.__pi_store;
	const hostLoad = globalThis.__pi_load;
	const hostExit = globalThis.__pi_exit;
	const hostDone = globalThis.__pi_done;

	delete globalThis.__pi_call_tool;
	delete globalThis.__pi_call_global;
	delete globalThis.__pi_output;
	delete globalThis.__pi_store;
	delete globalThis.__pi_load;
	delete globalThis.__pi_exit;
	delete globalThis.__pi_done;
	delete globalThis.WeakRef;
	delete globalThis.FinalizationRegistry;

	const stringify = JSON.stringify;
	const parse = JSON.parse;
	const promiseThen = Promise.prototype.then;
	const defineProperty = Object.defineProperty;
	const hasOwn = Object.prototype.hasOwnProperty;
	const isExtensible = Object.isExtensible;
	const ErrorCtor = Error;
	const TypeErrorCtor = TypeError;

	function serialize(value) {
		return value === undefined ? undefined : stringify(value);
	}

	function errorText(error) {
		const head = error.message ? error.name + ": " + error.message : String(error.name);
		const frames =
			typeof error.stack === "string"
				? error.stack
						.split("\n")
						.filter(
							(line) =>
								line.trim() &&
								line.trim() !== head &&
								!line.includes("codemode-shim.js"),
						)
				: [];
		return [head, ...frames].join("\n");
	}

	function format(value) {
		if (typeof value === "string") return value;
		if (value instanceof ErrorCtor) return errorText(value);
		if (typeof value === "number") return String(value);
		try {
			const json = stringify(value);
			return json === undefined ? String(value) : json;
		} catch {
			return String(value);
		}
	}

	function describeError(error) {
		try {
			if (error instanceof ErrorCtor) {
				return stringify({
					name: String(error.name),
					message: String(error.message),
					stack: errorText(error),
				});
			}
			return stringify({ message: String(format(error)) });
		} catch {
			return stringify({ message: "The script threw a value that cannot be described" });
		}
	}

	function outputText(value) {
		if (
			value === undefined ||
			value === null ||
			(typeof value !== "object" && typeof value !== "function")
		) {
			return String(value);
		}
		const json = stringify(value);
		return json === undefined ? String(value) : json;
	}

	function text(value) {
		let rendered;
		try {
			rendered = outputText(value);
		} catch (error) {
			throw new TypeErrorCtor(error instanceof ErrorCtor ? error.message : String(error));
		}
		hostOutput("text", rendered, undefined);
	}

	const IMAGE_EXPECTS =
		'image expects a non-empty image URL string, an object with image_url, or an image block { type: "image", data, mimeType }';

	function imageUrl(value) {
		if (typeof value === "string") return value;
		if (typeof value !== "object" || value === null || Array.isArray(value)) {
			throw new TypeErrorCtor(IMAGE_EXPECTS);
		}
		if (value.image_url !== undefined) {
			if (typeof value.image_url !== "string") throw new TypeErrorCtor(IMAGE_EXPECTS);
			return value.image_url;
		}
		if (typeof value.type !== "string") throw new TypeErrorCtor(IMAGE_EXPECTS);
		if (value.type !== "image") {
			throw new TypeErrorCtor('image only accepts image blocks, got "' + value.type + '"');
		}
		if (typeof value.data !== "string" || value.data === "") {
			throw new TypeErrorCtor("image expected image block data");
		}
		if (value.data.toLowerCase().startsWith("data:")) return value.data;
		return "data:;base64," + value.data;
	}

	const IMAGE_SIGNATURES = [
		["image/png", /^iVBORw0KGg/],
		["image/jpeg", /^[/]9j[/](?!9)/],
		["image/gif", /^R0lGOD[dl]h/],
		["image/webp", /^UklG.{8}RUJQ/],
	];

	function image(value) {
		const url = imageUrl(value);
		if (url === "") throw new TypeErrorCtor(IMAGE_EXPECTS);
		const colon = url.indexOf(":");
		const scheme = colon === -1 ? "" : url.slice(0, colon).toLowerCase();
		if (scheme === "http" || scheme === "https") {
			throw new TypeErrorCtor(
				"remote image URLs are not supported in tool outputs. Pass a base64 data URI instead",
			);
		}
		const comma = url.indexOf(",");
		const header = comma === -1 ? [] : url.slice(colon + 1, comma).split(";");
		if (
			scheme !== "data" ||
			comma === -1 ||
			header.slice(1).every((part) => part.toLowerCase() !== "base64")
		) {
			throw new TypeErrorCtor("invalid image output. Pass a base64 data URI instead");
		}
		const data = url.slice(comma + 1).replace(/\s+/g, "");
		if (data.length % 4 !== 0 || !/^[A-Za-z0-9+/]+={0,2}$/.test(data)) {
			throw new TypeErrorCtor(
				"invalid image output. The image data is not valid base64 (truncated or corrupted?)",
			);
		}
		const head = data.slice(0, 16);
		const signature = IMAGE_SIGNATURES.find(([, pattern]) => pattern.test(head));
		if (!signature) {
			throw new TypeErrorCtor(
				"invalid image output. The image data is not a PNG, JPEG, GIF, or WebP image",
			);
		}
		hostOutput("image", data, signature[0]);
	}

	function checkKey(name, key) {
		if (typeof key !== "string") throw new TypeErrorCtor(name + "() key must be a string");
	}

	function store(key, value) {
		checkKey("store", key);
		if (value === undefined) {
			hostStore(key, undefined);
			return;
		}
		let json;
		try {
			json = stringify(value);
		} catch (error) {
			throw new TypeErrorCtor(
				"store(" + stringify(key) + ") value is not JSON-serializable: " + format(error),
			);
		}
		if (json === undefined) {
			throw new TypeErrorCtor(
				"store(" + stringify(key) + ") value is not JSON-serializable",
			);
		}
		hostStore(key, json);
	}

	function load(key) {
		checkKey("load", key);
		return hostLoad(key);
	}

	function exit() {
		hostExit();
	}

	const consoleObj = {};
	for (const level of ["log", "info", "warn", "error", "debug"]) {
		consoleObj[level] = (...args) => {
			hostOutput("console", args.map(format).join(" "), undefined);
		};
	}
	Object.freeze(consoleObj);

	Object.defineProperty(globalThis, "console", {
		value: consoleObj,
		writable: true,
		enumerable: true,
		configurable: true,
	});
	Object.defineProperty(globalThis, "text", {
		value: text,
		writable: true,
		enumerable: true,
		configurable: true,
	});
	Object.defineProperty(globalThis, "image", {
		value: image,
		writable: true,
		enumerable: true,
		configurable: true,
	});
	Object.defineProperty(globalThis, "store", {
		value: store,
		writable: true,
		enumerable: true,
		configurable: true,
	});
	Object.defineProperty(globalThis, "load", {
		value: load,
		writable: true,
		enumerable: true,
		configurable: true,
	});
	Object.defineProperty(globalThis, "exit", {
		value: exit,
		writable: true,
		enumerable: true,
		configurable: true,
	});

	const comparable = (name) => name.toLowerCase().replace(/[^a-z0-9]/g, "");
	function guard(target, label, names, hint) {
		return new Proxy(target, {
			get(object, property, receiver) {
				if (
					typeof property !== "string" ||
					property in object ||
					property in Object.prototype ||
					property === "then" ||
					property === "toJSON"
				) {
					return Reflect.get(object, property, receiver);
				}
				const wanted = comparable(property);
				const exact = names.filter((name) => comparable(name) === wanted);
				const close =
					exact.length > 0
						? exact
						: names.filter(
								(name) =>
									wanted &&
									(comparable(name).includes(wanted) ||
										wanted.includes(comparable(name))),
							);
				let message = label + "." + property + " does not exist.";
				if (close.length > 0) {
					message +=
						" Did you mean " +
						close
							.slice(0, 5)
							.map((name) => label + "." + name)
							.join(", ") +
						"?";
				} else if (names.length <= 20) {
					message += " Available: " + names.join(", ") + ".";
				}
				if (hint) message += " " + hint;
				message += ' Check for a member with "' + property + '" in ' + label + ".";
				throw new TypeErrorCtor(message);
			},
		});
	}

	// Deliberate pi-rs ergonomics enhancement (scoped strictly to host tool/global call rejections):
	// Models routinely follow the `Promise.allSettled([...])` guideline and pass settled entries
	// straight to `text(x)` or `return`. Because standard JS `Error.prototype` keeps `name` and
	// `message` non-enumerable, `JSON.stringify({ status: "rejected", reason: err })` would erase
	// the rejection into `{"status":"rejected","reason":{}}` and hide actionable host guidance
	// (such as rejecting nested `background: true`).
	//
	// Defining a non-enumerable `toJSON` only on errors rejected by `makeCaller` preserves:
	// - legacy/pi oracle conformance for user-constructed errors (`text(new Error("x")) === "{}"`),
	// - `err instanceof Error`, `Object.keys(err)` (`[]`), and `console.*` formatting,
	// while ensuring JSON serialization of settled host-call rejections surfaces `{ name, message }`.
	function attachToolErrorToJson(error) {
		if (
			error instanceof ErrorCtor &&
			!hasOwn.call(error, "toJSON") &&
			isExtensible(error)
		) {
			defineProperty(error, "toJSON", {
				value() {
					return {
						name: String(this.name),
						message: String(this.message),
					};
				},
				writable: true,
				enumerable: false,
				configurable: true,
			});
		}
		return error;
	}

	function makeCaller(isGlobal, name, spread) {
		return (...args) =>
			new Promise((resolve, reject) => {
				let json;
				try {
					json = serialize(spread ? args : args[0]);
				} catch (error) {
					reject(attachToolErrorToJson(error));
					return;
				}
				const p = isGlobal ? callGlobal(name, json) : callTool(name, json);
				promiseThen.call(p, resolve, (error) => reject(attachToolErrorToJson(error)));
			});
	}

	globalThis.__pi_init = function __pi_init(toolsJson, globalsJson) {
		delete globalThis.__pi_init;
		const tools = Object.create(null);
		const allTools = [];
		for (const { name, jsName, description } of parse(toolsJson)) {
			const fn = makeCaller(false, name, false);
			if (!(jsName in tools)) {
				tools[jsName] = fn;
				allTools.push(Object.freeze({ name: jsName, description }));
			}
			if (!(name in tools)) tools[name] = fn;
		}
		Object.freeze(tools);
		Object.freeze(allTools);

		const toolsProxy = guard(
			tools,
			"tools",
			allTools.map((tool) => tool.name),
			"ALL_TOOLS lists every tool; searchTools(query) finds tools by topic.",
		);
		Object.defineProperty(globalThis, "tools", {
			value: toolsProxy,
			writable: true,
			enumerable: true,
			configurable: true,
		});
		Object.defineProperty(globalThis, "ALL_TOOLS", {
			value: allTools,
			writable: true,
			enumerable: true,
			configurable: true,
		});

		const namespaces = new Map();
		for (const { name, spread } of parse(globalsJson)) {
			const fn = makeCaller(true, name, spread);
			const dot = name.indexOf(".");
			if (dot === -1) {
				Object.defineProperty(globalThis, name, {
					value: fn,
					writable: true,
					enumerable: true,
					configurable: true,
				});
				continue;
			}
			const namespace = name.slice(0, dot);
			if (!namespaces.has(namespace)) namespaces.set(namespace, Object.create(null));
			namespaces.get(namespace)[name.slice(dot + 1)] = fn;
		}
		for (const [namespace, members] of namespaces) {
			Object.freeze(members);
			const value = guard(members, namespace, Object.keys(members));
			Object.defineProperty(globalThis, namespace, {
				value: value,
				writable: true,
				enumerable: true,
				configurable: true,
			});
		}
	};

	globalThis.__pi_run = function __pi_run(fn) {
		delete globalThis.__pi_run;
		let promise;
		try {
			promise = fn();
		} catch (error) {
			hostDone(false, describeError(error));
			return;
		}
		promiseThen.call(
			promise,
			(value) => {
				let json;
				try {
					json = serialize(value);
				} catch (error) {
					hostDone(false, describeError(error));
					return;
				}
				hostDone(true, json);
			},
			(error) => {
				hostDone(false, describeError(error));
			},
		);
	};
})();
