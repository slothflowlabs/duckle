import { invoke } from '@tauri-apps/api/core';
import type { CaseResult, TestSuite } from '../test-cases';

export type TestReport = {
    results: CaseResult[];
    /** The suite as it now stands on disk, when the run recorded expected rows. */
    suite?: TestSuite | null;
};

export async function testsLoad(workspacePath: string, pipelineId: string): Promise<TestSuite | null> {
    return await invoke<TestSuite | null>('tests_load', { workspacePath, pipelineId });
}

export async function testsSave(workspacePath: string, pipelineId: string, suite: TestSuite): Promise<void> {
    await invoke('tests_save', { workspacePath, pipelineId, suite });
}

export async function testsRun(
    workspacePath: string,
    pipelineId: string,
    options: { record?: boolean; caseName?: string },
): Promise<TestReport> {
    return await invoke<TestReport>('tests_run', {
        workspacePath,
        pipelineId,
        record: options.record ?? false,
        caseName: options.caseName ?? null,
    });
}
