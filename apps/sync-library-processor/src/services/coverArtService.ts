import type { PrismaClient } from '@prisma/client'
import crypto from 'crypto'
import logger from 'dev-logger'
import fs from 'fs/promises'
import path from 'path'
import sharp from 'sharp'
import type { IPersistCoverArt } from '../IPersistCoverArt.js'

class IgnCoverArtService implements IPersistCoverArt {
  private readonly coverArtDir: string
  private readonly prisma: PrismaClient

  constructor(prisma: PrismaClient) {
    this.coverArtDir = process.env.COVER_ART_PATH || './.game-assets/cover-art'
    this.prisma = prisma
  }

  /**
   * Initializes the cover art directory if it doesn't exist
   */
  async initialize(): Promise<void> {
    try {
      await fs.mkdir(this.coverArtDir, { recursive: true })
      logger.info(`Cover art directory initialized at: ${this.coverArtDir}`)
    } catch (error) {
      logger.error('Failed to create cover art directory', error)
      throw error
    }
  }

  /**
   * Generates a filename from the game title
   */
  private generateFilename(gameTitle: string): string {
    const hash = crypto.createHash('md5').update(gameTitle).digest('hex')
    return `${hash}.webp`
  }

  /**
   * Checks if cover art already exists for a game
   */
  async coverArtExists(gameTitle: string): Promise<boolean> {
    const filename = this.generateFilename(gameTitle)
    const filePath = path.join(this.coverArtDir, filename)

    try {
      await fs.access(filePath)
      return true
    } catch {
      return false
    }
  }

  /**
   * Downloads and processes cover art from IGN URL
   * Returns the filename of the saved cover art, or null if failed
   */
  private async downloadAndProcessCoverArt(
    gameTitle: string,
    ignUrl: string,
  ): Promise<string | null> {
    try {
      logger.debug(
        `Downloading cover art for game: ${gameTitle} from ${ignUrl}`,
      )

      const response = await fetch(ignUrl)

      if (!response.ok) {
        logger.warn(
          `Failed to download cover art for ${gameTitle}: ${response.status} ${response.statusText}`,
        )
        return null
      }

      const imageBuffer = Buffer.from(await response.arrayBuffer())

      const processedImage = await sharp(imageBuffer)
        .resize(320, 320, {
          fit: 'cover',
          position: 'center',
        })
        .webp({ quality: 80 })
        .toBuffer()

      const filename = this.generateFilename(gameTitle)
      const filePath = path.join(this.coverArtDir, filename)

      await fs.writeFile(filePath, processedImage)

      logger.debug(
        `Cover art saved for game: ${gameTitle} as ${filename}`,
      )

      return filename
    } catch (error) {
      logger.error(
        `Failed to process cover art for game: ${gameTitle}`,
        error,
      )
      return null
    }
  }

  /**
   * Atomically updates IGN cover art in PostgreSQL.
   *
   * Playnite cover art always takes priority.
   *
   * Normal updates:
   *   Only fill an empty coverArt field.
   *
   * Forced updates:
   *   May replace IGN cover art, but never Playnite cover art.
   *
   * Returns true if the database row was updated.
   */
  private async updateIgnCoverArt(
    gameId: number,
    filename: string,
    forceUpdate: boolean,
  ): Promise<boolean> {
    const result = await this.prisma.game.updateMany({
      where: {
        id: gameId,
        OR: forceUpdate
          ? [
              { coverArt: null },
              {
                coverArt: {
                  not: {
                    startsWith: 'playnite:',
                  },
                },
              },
            ]
          : [{ coverArt: null }],
      },
      data: {
        coverArt: filename,
      },
    })

    return result.count > 0
  }

  /**
   * Processes IGN cover art for a game.
   *
   * Playnite cover art is always protected.
   *
   * @param forceUpdate
   * If true, re-downloads IGN cover art even if a local file exists.
   * Forced updates cannot overwrite Playnite cover art.
   */
  async persistGameCoverArt(
    game: { id: number; title: string; coverArt: string | null },
    ignUrl: string,
    forceUpdate: boolean = false,
  ): Promise<boolean> {

    // Fast check: skip known Playnite cover art
    if (game.coverArt?.startsWith('playnite:')) {
      logger.debug(
        `Skipping IGN cover art for ${game.title}: Playnite cover exists`,
      )
      return false
    }

    // Reuse existing IGN cover art when available
    if (!forceUpdate && (await this.coverArtExists(game.title))) {
      const filename = this.generateFilename(game.title)

      const updated = await this.updateIgnCoverArt(
        game.id,
        filename,
        false,
      )

      if (updated) {
        logger.debug(
          `Reused existing IGN cover art for ${game.title}`,
        )
        return true
      }

      // The database may already reference this image.
      // Read the current value to distinguish an existing association
      // from an update rejected to preserve another cover.
      const currentGame = await this.prisma.game.findUnique({
        where: { id: game.id },
        select: { coverArt: true },
      })

      if (currentGame?.coverArt === filename) {
        logger.debug(
          `IGN cover art already associated with ${game.title}`,
        )
        return true
      }

      logger.debug(
        `Existing cover art preserved for ${game.title}`,
      )

      return false
    }

    // Download and process IGN cover art
    const coverArtFilename = await this.downloadAndProcessCoverArt(
      game.title,
      ignUrl,
    )

    if (!coverArtFilename) {
      logger.warn(
        `Failed to process cover art for game: ${game.title}`,
      )
      return false
    }

    // Atomic database update protects Playnite references
    const updated = await this.updateIgnCoverArt(
      game.id,
      coverArtFilename,
      forceUpdate,
    )

    if (updated) {
      logger.debug(
        `IGN cover art updated for ${game.title}`,
      )
    } else {
      logger.debug(
        `IGN cover art not applied for ${game.title}: existing cover preserved`,
      )
    }

    return updated
  }

  /**
   * Gets the full path to a cover art file for a game
   */
  getCoverArtPath(game: { id: number; title: string }): string {
    const filename = this.generateFilename(game.title)

    return path.join(this.coverArtDir, filename)
  }
}

export type { IPersistCoverArt } from '../IPersistCoverArt.js'
export { IgnCoverArtService as CoverArtService }
