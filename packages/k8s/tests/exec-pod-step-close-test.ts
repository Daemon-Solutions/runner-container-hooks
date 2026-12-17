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
  // eslint-disable-next-line @typescript-eslint/no-extraneous-class -- Mock constructor token for makeApiClient.
  CoreV1Api: class {},
  // eslint-disable-next-line @typescript-eslint/no-extraneous-class -- Mock constructor token for makeApiClient.
  BatchV1Api: class {},
  // eslint-disable-next-line @typescript-eslint/no-extraneous-class -- Mock constructor token for makeApiClient.
  AuthorizationV1Api: class {},
  Exec: class {
    exec = mockExec
  }
}))

import { execPodStep, ExecPodStepClosedBeforeStatusError } from '../src/k8s'

class MockWebSocket extends EventEmitter {
  readyState = 1
  ping = jest.fn()
  close = jest.fn(() => this.emit('close'))
}

describe('execPodStep close handling', () => {
  beforeEach(() => {
    mockExec.mockReset()
    process.env.ACTIONS_RUNNER_KUBERNETES_NAMESPACE = 'test-namespace'
  })

  afterEach(() => {
    delete process.env.ACTIONS_RUNNER_KUBERNETES_NAMESPACE
  })

  it('rejects with a typed error when the socket closes before a status frame', async () => {
    const socket = new MockWebSocket()
    mockExec.mockImplementation(async () => {
      setImmediate(() => socket.emit('close'))
      return socket
    })

    await expect(
      execPodStep(['sh'], 'pod', 'container')
    ).rejects.toBeInstanceOf(ExecPodStepClosedBeforeStatusError)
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
})
