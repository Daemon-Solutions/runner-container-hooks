import * as fs from 'fs'
import * as os from 'os'
import * as path from 'path'
import { RunScriptStepArgs } from 'hooklib'
import { runScriptStep } from '../src/hooks/run-script-step'
import { execPodStep } from '../src/k8s'
import { writeEntryPointScript } from '../src/k8s/utils'

jest.mock('@actions/core', () => ({ debug: jest.fn() }))

jest.mock('../src/k8s', () => ({ execPodStep: jest.fn() }))

jest.mock('../src/k8s/utils', () => ({
  formatError: jest.fn(error => String(error)),
  writeEntryPointScript: jest.fn()
}))

describe('runScriptStep exit code', () => {
  let tempDir: string

  beforeEach(() => {
    jest.resetAllMocks()
    tempDir = fs.mkdtempSync(path.join(os.tmpdir(), 'k8s-script-step-'))
    jest.mocked(writeEntryPointScript).mockReturnValue({
      containerPath: '/__w/_temp/script.sh',
      runnerPath: path.join(tempDir, 'script.sh')
    })
    jest.mocked(execPodStep).mockResolvedValue(17)
  })

  afterEach(() => {
    fs.rmSync(tempDir, { recursive: true, force: true })
  })

  it('returns a non-zero script exit code to the entrypoint', async () => {
    const args: RunScriptStepArgs = {
      workingDirectory: '/__w/repo',
      entryPoint: 'sh',
      entryPointArgs: ['-c', 'exit 17']
    }

    await expect(runScriptStep(args, { jobPod: 'job-pod' })).resolves.toBe(17)
  })
})
