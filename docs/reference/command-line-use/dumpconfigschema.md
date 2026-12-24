# `lightbus dumpconfigschema`

This command will output a [JSON schema](https://json-schema.org/) for the 
global bus configuration file.

The global bus configuration file is typically written as YAML, but it can also be written as JSON.
In which case, you can validate the structure against the JSON schema produced by this 
command.

This schema can also be loaded into some editors to provide auto-completion when 
editing your bus' configuration file.

!!! important

    Be careful not to confuse this command with `dumpschema`. The `dumpschema` 
    command dumps your bus' schema, whereas this `dumpconfigschema` simply 
    dumps the schema for your bus' configuration.
    

## Examples

Dump the configuration file schema to standard out:

```
lightbus dumpconfigschema
```

Dump the configuration file schema to a file:

```
lightbus dumpconfigschema --out my_schema.json
```

## Option reference

```
$ lightbus dumpconfigschema --help
usage: lightbus dumpconfigschema [-h] [--out FILE]

options:
  -h, --help           show this help message and exit

Dump config schema command arguments:
  --out FILE, -o FILE  File to write config schema to. If omitted the schema
                       will be written to standard out. (default: None)
```
