import { jsHookBit } from "../shared/hook-mask.js";

export interface HookRegistrationSnapshot {
  pluginId: string;
  callbackId: string;
}

interface HookRegistration extends HookRegistrationSnapshot {
  active: boolean;
}

export type HookRegistryChangeListener = (activeHookMask: number, hookRevision: number) => void;

/** Generation-local subscriptions, grouped in extension load order. */
export class GenerationHookRegistry {
  readonly #registrations: Map<string, Map<string, HookRegistration[]>>;
  readonly #activeCounts = new Map<string, number>();
  readonly #onChange?: HookRegistryChangeListener;
  #mask = 0n;
  #revision = 1;

  constructor(pluginIds: readonly string[], onChange?: HookRegistryChangeListener) {
    // Reserve every extension's position, including those with no initial hooks.
    this.#registrations = new Map(pluginIds.map((pluginId) => [pluginId, new Map()]));
    this.#onChange = onChange;
  }

  activeHookMask(): number {
    return Number(this.#mask);
  }

  hookRevision(): number {
    return this.#revision;
  }

  subscribe(pluginId: string, hook: string, callbackId: string): () => void {
    const hooks = this.#registrations.get(pluginId);
    if (!hooks) throw new Error(`Unknown JavaScript extension: ${pluginId}`);
    const registration: HookRegistration = { pluginId, callbackId, active: true };
    const registrations = hooks.get(hook) ?? [];
    registrations.push(registration);
    hooks.set(hook, registrations);
    const prevCount = this.#activeCounts.get(hook) ?? 0;
    this.#activeCounts.set(hook, prevCount + 1);
    if (prevCount === 0) {
      const bit = jsHookBit(hook);
      if (bit !== undefined) this.#mask |= bit;
    }
    this.#bumpRevision();
    return () => {
      if (!registration.active) return;
      registration.active = false;
      if (!this.#registrations.has(pluginId)) return;
      const current = this.#activeCounts.get(hook) ?? 0;
      if (current <= 1) {
        this.#activeCounts.delete(hook);
        const bit = jsHookBit(hook);
        if (bit !== undefined) this.#mask &= ~bit;
      } else {
        this.#activeCounts.set(hook, current - 1);
      }
      this.#bumpRevision();
    };
  }

  snapshot(hook: string): HookRegistrationSnapshot[] {
    return [...this.#registrations.values()].flatMap((hooks) =>
      (hooks.get(hook) ?? [])
        .filter((registration) => registration.active)
        .map(({ pluginId, callbackId }) => ({ pluginId, callbackId })),
    );
  }

  removePlugin(pluginId: string): void {
    if (!this.#registrations.delete(pluginId)) return;
    this.#recomputeMask();
    this.#bumpRevision();
  }

  clear(): void {
    this.#registrations.clear();
    this.#activeCounts.clear();
    this.#mask = 0n;
  }

  #recomputeMask(): void {
    this.#activeCounts.clear();
    let mask = 0n;
    for (const hooks of this.#registrations.values()) {
      for (const [hook, entries] of hooks) {
        let activeCount = 0;
        for (const entry of entries) {
          if (entry.active) activeCount += 1;
        }
        if (activeCount > 0) {
          this.#activeCounts.set(hook, (this.#activeCounts.get(hook) ?? 0) + activeCount);
          const bit = jsHookBit(hook);
          if (bit !== undefined) mask |= bit;
        }
      }
    }
    this.#mask = mask;
  }

  #bumpRevision(): void {
    this.#revision += 1;
    this.#onChange?.(this.activeHookMask(), this.#revision);
  }
}
