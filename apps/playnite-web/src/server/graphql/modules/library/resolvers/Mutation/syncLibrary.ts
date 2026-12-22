import { defaultSettings } from 'apps/playnite-web/src/server/librarySetting'
import logger from '../../../../../logger'
import { getClient } from '../../../../../mqtt'
import { hasIdentity } from '../../../../../oid'
import type { MutationResolvers } from './../../../../../../../.generated/types.generated'

export const syncLibrary: NonNullable<
  MutationResolvers['syncLibrary']
> = async (_parent, _arg, _ctx) => {
  const totalStart = Date.now()
  const user = await _ctx.identityService.authorize(_ctx.jwt?.payload)
  const userId = user.id

  if (!userId || !hasIdentity(userId)) {
    throw new Error('Invalid OID format.')
  }

  // Avoid logging the complete library payload or user credentials.
  logger.info(
    `Syncing library ${_arg.libraryData.libraryId} for user ${userId.id}`,
  )

  const upsertStart = Date.now()
  logger.info('[SYNC DEBUG] Starting library upsert')
  const library = await _ctx.db.library.upsert({
    where: {
      playniteId_userId: {
        playniteId: _arg.libraryData.libraryId,
        userId: userId.id,
      },
    },
    create: {
      playniteId: _arg.libraryData.libraryId,
      User: {
        connect: { id: userId.id },
      },
      name: _arg.libraryData.name ?? 'Default Library',
    },
    update: {
      name: _arg.libraryData.name ?? 'Default Library',
    },
  })

  const libraryId = library.id
  logger.info(
    `[SYNC DEBUG] Library upsert completed in ${Date.now() - upsertStart} ms (ID: ${libraryId})`,
  )

  const settingsStart = Date.now()
  logger.info('[SYNC DEBUG] Starting library settings creation')
  const settings = Object.values(defaultSettings)
  await _ctx.db.librarySetting.createMany({
    data: settings.map((setting) => ({
      libraryId: libraryId,
      name: setting.id,
      value:
        setting?.[setting.id] ?? (Array.isArray(setting.value) ? [] : null),
      dataType: setting.dataType,
    })),
    skipDuplicates: true,
  })
  logger.info(
    `[SYNC DEBUG] Library settings created in ${Date.now() - settingsStart} ms`,
  )

  const mqttStart = Date.now()
  logger.info('[SYNC DEBUG] Connecting to MQTT')
  const mqtt = await getClient()
  logger.info(
    `[SYNC DEBUG] MQTT client obtained in ${Date.now() - mqttStart} ms`,
  )

  const serializationStart = Date.now()
  logger.info('[SYNC DEBUG] Starting JSON serialization')
  const payload = JSON.stringify({
    libraryId,
    userId: userId.id,
    libraryData: _arg.libraryData,
  })
  const payloadBytes = Buffer.byteLength(payload, 'utf8')
  logger.info(
    `[SYNC DEBUG] JSON serialized in ${Date.now() - serializationStart} ms; payload size: ${payloadBytes} bytes (${(payloadBytes / 1024 / 1024).toFixed(2)} MiB)`,
  )

  const publishStart = Date.now()
  try {
    logger.info('[SYNC DEBUG] Starting MQTT publication (QoS 2)')
    await mqtt.publish('playnite-web/library/sync', payload, { qos: 2 })
    logger.info(
      `[SYNC DEBUG] MQTT publication completed in ${Date.now() - publishStart} ms`,
    )
    logger.info(`Published library sync message for library ${libraryId}`)
  } catch (error) {
    logger.error(
      `Error publishing library sync MQTT message for library ${libraryId} after ${Date.now() - publishStart} ms`,
      error,
    )
    throw new Error('Failed to publish library sync message')
  }

  logger.info(
    `Library ${libraryId} sync initiated successfully in ${Date.now() - totalStart} ms`,
  )
  return library
}
