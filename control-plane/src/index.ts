import { loadConfig } from './config.js'
import { buildServer } from './server.js'

async function main(): Promise<void> {
  const config = loadConfig()
  const built = await buildServer(config)
  built.scheduler.start()
  await built.app.listen({ host: config.host, port: config.port })
  console.log(`控制面已启动：http://${config.host}:${config.port}`)

  let stopping = false
  const stop = async () => {
    if (stopping) return
    stopping = true
    console.log('收到退出信号，正在关闭')
    await built.close()
    process.exit(0)
  }
  process.on('SIGTERM', () => void stop())
  process.on('SIGINT', () => void stop())
}

void main().catch((error: unknown) => {
  console.error(error instanceof Error ? error.message : error)
  process.exit(1)
})
