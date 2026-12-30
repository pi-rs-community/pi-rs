export interface NativeExtensionContext {
  query(operation: string): string;
  notify(operation: string): void;
  request(operation: string, requestId?: string): Promise<string>;
  prepareRequest?(): string;
  cancelRequest?(requestId: string): void;
  update?(result: string): void;
  bashData?(data: Uint8Array): void;
  providerStreamEvent?(eventJson: string): void;
  providerStreamError?(message: string): void;
}

export interface NativeHookBridge {
  updateGenerationHooks(
    generationId: string,
    activeHookMask: number,
    hookRevision: number,
  ): void;
}

export interface NativeBinding {
  runPi(
    arguments_: string[],
    dispatch: (
      operation: string,
      context?: NativeExtensionContext,
      hookBridge?: NativeHookBridge,
    ) => Promise<string>,
    apiKeyOverride?: string,
  ): Promise<number | void>;
  setScrubbedApiKeyOverride?(apiKeyOverride?: string): void;
  executeCodingTool?(
    cwd: string,
    toolName: string,
    inputJson: string,
  ): Promise<string>;
}

let activeNativeBinding: NativeBinding | undefined;

export function setActiveNativeBinding(binding: NativeBinding | undefined): void {
  activeNativeBinding = binding;
}

export function getActiveNativeBinding(): NativeBinding | undefined {
  return activeNativeBinding;
}
