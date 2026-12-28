import { invoke } from '@tauri-apps/api/core';
import type { CatalogView } from '../tauri-bridge';

export async function workspaceCatalog(workspace: string): Promise<CatalogView> {
    return await invoke<CatalogView>('workspace_catalog', { workspace });
}

export async function workspaceCatalogRebuild(workspace: string): Promise<CatalogView> {
    return await invoke<CatalogView>('workspace_catalog_rebuild', { workspace });
}

export async function workspaceCatalogAnnotate(args: {
    workspace: string;
    pipelines: boolean;
    name: string;
    owner?: string | null;
    contact?: string | null;
    description?: string | null;
    tags?: string[] | null;
}): Promise<CatalogView> {
    return await invoke<CatalogView>('workspace_catalog_annotate', args);
}

/** Reads the live schema, opening the source only on explicit user action. */
export async function workspaceCatalogInspect(
    workspace: string,
    asset: string,
): Promise<string[]> {
    return await invoke<string[]>('workspace_catalog_inspect', { workspace, asset });
}
