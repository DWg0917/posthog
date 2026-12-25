import { killGracefully } from '../../utils/utils'
import { captureException } from '../posthog'
import { createRedisClient } from './redis'

jest.mock('ioredis', () => {
    const { EventEmitter } = jest.requireActual<typeof import('node:events')>('node:events')
    return jest.fn(() => Object.assign(new EventEmitter(), { info: jest.fn().mockResolvedValue('OK') }))
})
jest.mock('../../utils/utils', () => ({ killGracefully: jest.fn() }))
jest.mock('../../utils/logger', () => ({ logger: { error: jest.fn(), info: jest.fn() } }))
jest.mock('../posthog', () => ({ captureException: jest.fn() }))

describe('Redis connection errors during a self-managed election', () => {
    beforeEach(() => {
        jest.useFakeTimers()
        jest.replaceProperty(process, 'env', { ...process.env, SELF_MANAGED_REDIS_FAILOVER: 'true' })
    })

    afterEach(() => {
        jest.useRealTimers()
        jest.restoreAllMocks()
        jest.clearAllMocks()
    })

    it('forgets prior failures on ready and tolerates a burst within each election', async () => {
        const client = await createRedisClient('redis://redis-router:6379')
        for (let election = 0; election < 3; election++) {
            for (let i = 0; i < 15; i++) {
                client.emit('error', new Error('connection reset'))
                jest.advanceTimersByTime(800)
            }
            client.emit('ready')
            jest.advanceTimersByTime(60_000)
        }
        expect(killGracefully).not.toHaveBeenCalled()
    })

    it('still terminates after sustained failure of a required connection', async () => {
        const client = await createRedisClient('redis://redis-router:6379')
        for (let i = 0; i < 11; i++) {
            client.emit('error', new Error('unavailable'))
        }
        expect(killGracefully).not.toHaveBeenCalled()
        jest.advanceTimersByTime(15_000)
        client.emit('error', new Error('still unavailable'))
        expect(killGracefully).toHaveBeenCalledTimes(1)
    })

    it('leaves the upstream threshold in effect without the deployment setting', async () => {
        delete process.env.SELF_MANAGED_REDIS_FAILOVER
        const client = await createRedisClient('redis://redis-router:6379')
        for (let i = 0; i < 10; i++) {
            client.emit('error', new Error('unavailable'))
        }
        expect(killGracefully).not.toHaveBeenCalled()
        client.emit('error', new Error('unavailable'))
        expect(killGracefully).toHaveBeenCalledTimes(1)
    })

    it('keeps optional connections nonfatal and reports the first error only', async () => {
        const client = await createRedisClient('redis://redis-router:6379', {}, 'optional', false)
        for (let i = 0; i < 20; i++) {
            client.emit('error', new Error('unavailable'))
            client.emit('ready')
            jest.advanceTimersByTime(2000)
        }
        expect(killGracefully).not.toHaveBeenCalled()
        expect(captureException).toHaveBeenCalledTimes(1)
    })
})
