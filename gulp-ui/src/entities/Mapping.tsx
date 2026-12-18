import { App } from "./App"

export namespace Mapping {
  export namespace Type {
    export interface Plugin {
      name: string
      methods: Method[]
    }

    export interface Method {
      name: string
      mappings: string[]
    }
  }

  export interface Raw {
    metadata: {
      plugin: string[]
    }
    filename: string
    mapping_ids: string[]
  }

  export class Entity {
    public static parse(raw: Mapping.Raw[]): Mapping.Type.Plugin[] {
      const plugins = new Map<string, Mapping.Type.Plugin>()
      for (const { metadata, filename, mapping_ids } of raw) {
        const name = metadata.plugin[0]
        const plugin = plugins.get(name) ?? { name, methods: [] }
        plugin.methods.push({ name: filename, mappings: mapping_ids })
        plugins.set(name, plugin)
      }
      return [...plugins.values()]
    }

    public static plugins = (app: App.Type): Mapping.Type.Plugin['name'][] =>
      app.target.mappings.map((p) => p.name).sort((a, b) => a.localeCompare(b))

    /** Match mapping metadata to the source or bytecode name of the same plugin. */
    public static files = (app: App.Type, plugin?: string): Mapping.Type.Method[] => {
      if (!plugin) return []
      const name = plugin.replace(/\.pyc?$/, '')
      return app.target.mappings
        .filter((entry) => entry.name.replace(/\.pyc?$/, '') === name)
        .flatMap((entry) => entry.methods)
    }

    public static methods = (
      app: App.Type,
      plugin?: Mapping.Type.Plugin['name'],
    ): Mapping.Type.Method['name'][] =>
      Mapping.Entity.files(app, plugin).map((m) => m.name).sort((a, b) => a.localeCompare(b))

    public static mappings = (
      app: App.Type,
      plugin?: Mapping.Type.Plugin['name'],
      method?: Mapping.Type.Method['name'],
    ): string[] =>
      [...(Mapping.Entity.files(app, plugin).find((m) => m.name === method)?.mappings ?? [])]
        .sort((a, b) => a.localeCompare(b))
  }
}
