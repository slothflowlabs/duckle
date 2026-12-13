import { createContext } from 'react';
import type { Column } from '../../pipeline-types';
import type { ConnectionPayload, RepoItem, RoutinePayload } from '../../repo-types';

export type ActiveContext = {
    id: string;
    name: string;
    variables: { key: string; value: string; secret?: boolean }[];
};

export type FieldContextValue = {
    upstreamSchema: Column[];
    nodeSchema: Column[];
    repoItems: RepoItem[];
    /** Workspace root, for resolving the ${workspace}/${projectroot} builtins. */
    workspacePath?: string | null;
    /** The context whose variables fields can bind to (if any). */
    activeContext?: ActiveContext;
    /** The selected node's current properties, so a field can read sibling
     *  values (e.g. the DuckLake snapshot picker needs the catalog `path`). */
    nodeProps?: Record<string, unknown>;
    /** The selected node's component, e.g. `src.postgres`. */
    componentId?: string;
    /** Set several of the node's properties in one update (#413: a picked table
     *  fills its schema field too). One update, because two in a row would each
     *  start from the same properties and the second would undo the first. */
    setNodeProps?: (patch: Record<string, unknown>) => void;
    onPickConnection?: (payload: ConnectionPayload, connectionId: string) => void;
    onPickRoutine?: (payload: RoutinePayload, routineId: string) => void;
};

export const FieldContext = createContext<FieldContextValue>({
    upstreamSchema: [],
    nodeSchema: [],
    repoItems: [],
});
