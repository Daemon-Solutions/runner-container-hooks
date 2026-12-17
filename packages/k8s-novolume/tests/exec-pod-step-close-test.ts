import { EventEmitter } from 'events'

const mockExec = jest.fn()

jest.mock('@actions/core', () => ({
  debug: jest.fn(),
  warning: jest.fn(),
  error: jest.fn()
}))

jest.mock('@kubernetes/client-node', () => ({
  KubeConfig: class {
    loadFromDefault = jest.fn()
    makeApiClient = jest.fn()
  },
  CoreV1Api: jest.fn(),
  BatchV1Api: jest.fn(),
  AuthorizationV1Api: jest.fn(),
  Exec: class {
    exec = mockExec
  }
}))

import { execPodStep, ExecPodStepClosedBeforeStatusError } from '../src/k8s'

class MockWebSocket extends EventEmitter {
  readyState = 1
  ping = jest.fn()
  close = jest.fn(() => this.drop())

  drop(): void {
    this.readyState = 3
    this.emit('close')
  }
}

interface StatusResponse {
  status: string
  code?: number
  message?: string
}

function deliverStatus(
  callback: (response: StatusResponse) => Promise<void> | void,
  response: StatusResponse
): void {
  setImmediate(() => void callback(response))
}

describe('execPodStep close handling', () => {
  beforeEach(() => {
    mockExec.mockReset()
    process.env.ACTIONS_RUNNER_KUBERNETES_NAMESPACE = 'test-namespace'
  })

  afterEach(() => {
    delete process.env.ACTIONS_RUNNER_KUBERNETES_NAMESPACE
    delete process.env.ACTIONS_RUNNER_EXEC_RESUME_ENABLED
    delete process.env.ACTIONS_RUNNER_HEARTBEAT_PERIOD_MS
    delete process.env.ACTIONS_RUNNER_HEARTBEAT_DEADLINE_MS
    jest.useRealTimers()
  })

  it('keeps typed close-before-status behavior when recovery is disabled', async () => {
    const socket = new MockWebSocket()
    mockExec.mockImplementation(async () => {
      setImmediate(() => socket.drop())
      return socket
    })

    await expect(
      execPodStep(['sh'], 'pod', 'container', undefined, {
        resume: { sentinelPath: '/__w/_temp/step.exit' }
      })
    ).rejects.toBeInstanceOf(ExecPodStepClosedBeforeStatusError)
    expect(mockExec).toHaveBeenCalledTimes(1)
  })

  it('resolves zero for a Success status frame without an exit code', async () => {
    const socket = new MockWebSocket()
    mockExec.mockImplementation(
      async (
        _namespace,
        _pod,
        _container,
        _command,
        _stdout,
        _stderr,
        _stdin,
        _tty,
        status
      ) => {
        setImmediate(() => void status({ status: 'Success' }))
        return socket
      }
    )

    await expect(execPodStep(['sh'], 'pod', 'container')).resolves.toBe(0)
  })

  it('does not recover a genuine Failure status frame', async () => {
    process.env.ACTIONS_RUNNER_EXEC_RESUME_ENABLED = 'true'
    const socket = new MockWebSocket()
    mockExec.mockImplementation(async (...args: unknown[]) => {
      const callback = args[8] as (response: StatusResponse) => Promise<void>
      deliverStatus(callback, {
        status: 'Failure',
        message: 'command failed'
      })
      return socket
    })

    await expect(
      execPodStep(['sh'], 'pod', 'container', undefined, {
        resume: { sentinelPath: '/__w/_temp/step.exit' }
      })
    ).rejects.toThrow('command failed')
    expect(mockExec).toHaveBeenCalledTimes(1)
  })

  it('rejects a heartbeat timeout before socket close can trigger recovery', async () => {
    jest.useFakeTimers()
    process.env.ACTIONS_RUNNER_EXEC_RESUME_ENABLED = '1'
    process.env.ACTIONS_RUNNER_HEARTBEAT_PERIOD_MS = '1'
    process.env.ACTIONS_RUNNER_HEARTBEAT_DEADLINE_MS = '1'
    const socket = new MockWebSocket()
    mockExec.mockResolvedValue(socket)

    const result = execPodStep(['sh'], 'pod', 'container', undefined, {
      resume: { sentinelPath: '/__w/_temp/step.exit' }
    })
    const expectation = expect(result).rejects.toThrow(
      'WebSocket heartbeat timeout'
    )
    await Promise.resolve()
    await jest.advanceTimersByTimeAsync(3)

    await expectation
    expect(mockExec).toHaveBeenCalledTimes(1)
  })

  it.each([
    ['missing', undefined],
    ['invalid', 'not-an-exit-code\n']
  ])(
    'falls back to the typed close error when the sentinel is %s',
    async (_case, sentinelValue) => {
      process.env.ACTIONS_RUNNER_EXEC_RESUME_ENABLED = 'true'
      const scriptSocket = new MockWebSocket()
      const waiterSockets: MockWebSocket[] = []
      mockExec
        .mockImplementationOnce(async () => {
          setImmediate(() => scriptSocket.drop())
          return scriptSocket
        })
        .mockImplementation(async (...args: unknown[]) => {
          const stdout = args[4] as NodeJS.WritableStream
          const callback = args[8] as (
            response: StatusResponse
          ) => Promise<void>
          const waiterSocket = new MockWebSocket()
          waiterSockets.push(waiterSocket)
          if (sentinelValue !== undefined) stdout.write(sentinelValue)
          deliverStatus(
            callback,
            sentinelValue === undefined
              ? { status: 'Failure', message: 'not found' }
              : { status: 'Success' }
          )
          return waiterSocket
        })

      await expect(
        execPodStep(['sh'], 'pod', 'container', undefined, {
          resume: {
            sentinelPath: '/__w/_temp/step.exit',
            config: { maxAttempts: 2, pollIntervalMs: 1, deadlineMs: 1000 }
          }
        })
      ).rejects.toBeInstanceOf(ExecPodStepClosedBeforeStatusError)
      expect(mockExec).toHaveBeenCalledTimes(3)
      expect(waiterSockets).toHaveLength(2)
      for (const socket of waiterSockets) {
        expect(socket.close).toHaveBeenCalledTimes(1)
      }
    }
  )

  it('bounds repeated sentinel waiter stream drops', async () => {
    process.env.ACTIONS_RUNNER_EXEC_RESUME_ENABLED = 'true'
    const scriptSocket = new MockWebSocket()
    const waiterSockets = [
      new MockWebSocket(),
      new MockWebSocket(),
      new MockWebSocket()
    ]
    mockExec.mockImplementationOnce(async () => {
      setImmediate(() => scriptSocket.drop())
      return scriptSocket
    })
    for (const waiterSocket of waiterSockets) {
      mockExec.mockImplementationOnce(async () => {
        setImmediate(() => waiterSocket.drop())
        return waiterSocket
      })
    }

    await expect(
      execPodStep(['sh'], 'pod', 'container', undefined, {
        resume: {
          sentinelPath: '/__w/_temp/step.exit',
          config: { maxAttempts: 3, pollIntervalMs: 1, deadlineMs: 1000 }
        }
      })
    ).rejects.toBeInstanceOf(ExecPodStepClosedBeforeStatusError)
    expect(mockExec).toHaveBeenCalledTimes(4)
    for (const socket of waiterSockets) {
      expect(socket.readyState).toBe(3)
    }
  })

  it('closes a silent sentinel waiter and falls back when the deadline expires', async () => {
    process.env.ACTIONS_RUNNER_EXEC_RESUME_ENABLED = 'true'
    const scriptSocket = new MockWebSocket()
    const waiterSocket = new MockWebSocket()
    mockExec
      .mockImplementationOnce(async () => {
        setImmediate(() => scriptSocket.drop())
        return scriptSocket
      })
      // The waiter neither reports status nor closes on its own.
      .mockImplementationOnce(async () => waiterSocket)

    await expect(
      execPodStep(['sh'], 'pod', 'container', undefined, {
        resume: {
          sentinelPath: '/__w/_temp/step.exit',
          config: { maxAttempts: 5, pollIntervalMs: 1, deadlineMs: 20 }
        }
      })
    ).rejects.toBeInstanceOf(ExecPodStepClosedBeforeStatusError)
    expect(mockExec).toHaveBeenCalledTimes(2)
    expect(waiterSocket.close).toHaveBeenCalledTimes(1)
    expect(waiterSocket.readyState).toBe(3)
  })

  it('recovers the recorded exit code without rerunning the script', async () => {
    process.env.ACTIONS_RUNNER_EXEC_RESUME_ENABLED = '1'
    const scriptSocket = new MockWebSocket()
    const waiterSocket = new MockWebSocket()
    mockExec
      .mockImplementationOnce(async () => {
        setImmediate(() => scriptSocket.drop())
        return scriptSocket
      })
      .mockImplementationOnce(async (...args: unknown[]) => {
        const stdout = args[4] as NodeJS.WritableStream
        const callback = args[8] as (response: StatusResponse) => Promise<void>
        stdout.write('23\n')
        // Kubernetes may report status before the exec promise returns its
        // socket. The late-retained waiter socket must still be closed.
        void callback({ status: 'Success' })
        return waiterSocket
      })

    await expect(
      execPodStep(['sh'], 'pod', 'container', undefined, {
        resume: {
          sentinelPath: '/__w/_temp/step.exit',
          config: { maxAttempts: 2, pollIntervalMs: 1, deadlineMs: 1000 }
        }
      })
    ).resolves.toBe(23)
    expect(mockExec).toHaveBeenCalledTimes(2)
    expect(waiterSocket.close).toHaveBeenCalledTimes(1)
  })
})
