import * as fs from 'fs'
import * as path from 'path'
import { spawnSync, SpawnSyncReturns } from 'child_process'
import { writeRunScript } from '../src/k8s/utils'

describe('run-script exit-code sentinel wrapper', () => {
  let tempDir: string

  beforeEach(() => {
    tempDir = fs.mkdtempSync(path.join(process.cwd(), '.run-script-wrapper-'))
    process.env.RUNNER_TEMP = tempDir
  })

  afterEach(() => {
    delete process.env.RUNNER_TEMP
    fs.rmSync(tempDir, { recursive: true, force: true })
  })

  function runLocally(
    generated: ReturnType<typeof writeRunScript>,
    localSentinel: string
  ): SpawnSyncReturns<string> {
    const script = fs
      .readFileSync(generated.runnerPath, 'utf8')
      .split(generated.sentinelPath)
      .join(localSentinel)
    const localScript = path.join(tempDir, 'wrapper.sh')
    fs.writeFileSync(localScript, script)
    return spawnSync('sh', ['-e', localScript], { encoding: 'utf8' })
  }

  it.each([0, 19])(
    'atomically records and propagates exit code %s',
    expectedCode => {
      const generated = writeRunScript(
        tempDir,
        'sh',
        ['-c', `'exit ${expectedCode}'`],
        undefined,
        undefined,
        true
      )
      const localSentinel = path.join(tempDir, 'result.exit')
      const script = fs.readFileSync(generated.runnerPath, 'utf8')

      const result = runLocally(generated, localSentinel)

      expect(script).toContain('exit_code=$?')
      expect(script).toContain(generated.sentinelPath)
      expect(result.status).toBe(expectedCode)
      expect(fs.readFileSync(localSentinel, 'utf8')).toBe(`${expectedCode}\n`)
      expect(fs.existsSync(`${localSentinel}.tmp`)).toBe(false)
    }
  )

  it('uses a unique sentinel per invocation', () => {
    const first = writeRunScript(
      tempDir,
      'true',
      undefined,
      undefined,
      undefined,
      true
    )
    const second = writeRunScript(
      tempDir,
      'true',
      undefined,
      undefined,
      undefined,
      true
    )

    expect(first.sentinelPath).not.toBe(second.sentinelPath)
    expect(first.sentinelPath).toBe(`${first.containerPath}.exit`)
  })

  it('preserves the working directory, path and escaped environment', () => {
    const workDir = path.join(tempDir, 'work')
    const binDir = path.join(tempDir, 'bin')
    fs.mkdirSync(workDir)
    fs.mkdirSync(binDir)
    const tool = path.join(binDir, 'wrapper-probe-tool')
    fs.writeFileSync(
      tool,
      '#!/bin/sh\nprintf "%s\\n%s\\n" "$(pwd)" "$TRICKY" > out.txt\nexit 3\n'
    )
    fs.chmodSync(tool, 0o755)
    const tricky = 'a "quoted" $HOME `id` \\ back'
    const generated = writeRunScript(
      workDir,
      'wrapper-probe-tool',
      [],
      [binDir],
      { TRICKY: tricky },
      true
    )
    const localSentinel = path.join(tempDir, 'result.exit')

    const result = runLocally(generated, localSentinel)

    expect(result.status).toBe(3)
    expect(fs.readFileSync(localSentinel, 'utf8')).toBe('3\n')
    const [cwd, envValue] = fs
      .readFileSync(path.join(workDir, 'out.txt'), 'utf8')
      .split('\n')
    expect(fs.realpathSync(cwd)).toBe(fs.realpathSync(workDir))
    expect(envValue).toBe(tricky)
  })

  it('propagates the command result when the sentinel cannot be written', () => {
    const generated = writeRunScript(
      tempDir,
      'sh',
      ['-c', `'exit 37'`],
      undefined,
      undefined,
      true
    )
    const unwritableSentinel = path.join(tempDir, 'missing', 'result.exit')

    const result = runLocally(generated, unwritableSentinel)

    expect(result.status).toBe(37)
    expect(fs.existsSync(unwritableSentinel)).toBe(false)
  })

  it('uses the original exec wrapper and propagates the exit code when disabled', () => {
    const generated = writeRunScript(
      tempDir,
      'sh',
      ['-c', `'exit 23'`],
      undefined,
      undefined,
      false
    )
    const script = fs.readFileSync(generated.runnerPath, 'utf8')
    const localSentinel = path.join(tempDir, 'result.exit')

    expect(script).toBe(`#!/bin/sh -l
set -e
rm "$0" # remove script after running

cd ${tempDir} && \
exec  sh -c 'exit 23'
`)
    expect(script).not.toContain('exit_code=$?')
    expect(script).not.toContain(generated.sentinelPath)

    const result = runLocally(generated, localSentinel)

    expect(result.status).toBe(23)
    expect(fs.existsSync(localSentinel)).toBe(false)
  })
})
