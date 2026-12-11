namespace Akka.Durable.FSharp

open System
open System.Collections.Generic
open System.Collections.Immutable
open System.Reflection
open System.Runtime.CompilerServices
open System.Runtime.Serialization
open System.Text.Json
open System.Text.Json.Serialization
open System.Text.Json.Serialization.Metadata
open Akka.Actor
open Akka.Durable
open Akka.Hosting
open Akka.Serialization
open Microsoft.FSharp.Reflection

module private Payloads =
    let options =
        let options = JsonSerializerOptions(TypeInfoResolver = DefaultJsonTypeInfoResolver())
        options.Converters.Add(JsonFSharpConverter())
        options.MakeReadOnly()
        options

    let rec private typeName (payloadType: Type) =
        if payloadType.IsSZArray then typeName (nonNull (payloadType.GetElementType())) + "[]"
        else
            let assembly = payloadType.Assembly.GetName().Name
            if payloadType.IsGenericType then
                let arguments = payloadType.GetGenericArguments() |> Array.map typeName |> String.concat ","
                $"{payloadType.GetGenericTypeDefinition().FullName}[{arguments}]@{assembly}"
            else $"{payloadType.FullName}@{assembly}"

    let manifest payloadType = "durable-fsharp-json-v1:" + typeName payloadType

    let isUnion (payloadType: Type) = FSharpType.IsUnion(payloadType)

    let isSignalUnion payloadType =
        isUnion payloadType &&
        not (payloadType.GetCustomAttributes<CompilationRepresentationAttribute>()
             |> Seq.exists (fun attribute ->
                 attribute.Flags.HasFlag(CompilationRepresentationFlags.UseNullAsTrueValue)))

    let private isMapOrSet (payloadType: Type) =
        payloadType.IsGenericType &&
            (payloadType.GetGenericTypeDefinition() = typedefof<Map<_, _>> ||
             payloadType.GetGenericTypeDefinition() = typedefof<Set<_>>)

    let isPayload (payloadType: Type) =
        FSharpType.IsRecord(payloadType) || isUnion payloadType || FSharpType.IsTuple(payloadType) || isMapOrSet payloadType

    let validate (root: Type) =
        let visited = HashSet<Type>()

        let rec visit (payloadType: Type) =
            if visited.Add(payloadType) then
                let unsupported () =
                    invalidOp $"F# workflow payload [{root}] cannot store [{payloadType}]. Use public records, unions, tuples, collections or scalar values."

                if not payloadType.IsVisible then unsupported ()
                if WorkValues.IsScalar(payloadType) || payloadType = typeof<unit> then ()
                elif payloadType.IsSZArray then visit (nonNull (payloadType.GetElementType()))
                elif FSharpType.IsTuple(payloadType) then
                    FSharpType.GetTupleElements(payloadType) |> Array.iter visit
                elif FSharpType.IsRecord(payloadType) then
                    FSharpType.GetRecordFields(payloadType) |> Array.iter (fun field -> visit field.PropertyType)
                elif FSharpType.IsUnion(payloadType) then
                    for case in FSharpType.GetUnionCases(payloadType) do
                        case.GetFields() |> Array.iter (fun field -> visit field.PropertyType)
                elif isMapOrSet payloadType then
                    payloadType.GetGenericArguments() |> Array.iter visit
                else unsupported ()
                options.GetTypeInfo(payloadType) |> ignore

        visit root

type private PayloadSerializer(system: ExtendedActorSystem, payloadTypes: Type array) =
    inherit SerializerWithStringManifest(system)

    let typesByManifest = Dictionary<string, Type>(StringComparer.Ordinal)
    let manifests = Dictionary<Type, string>()

    do
        for payloadType in payloadTypes do
            Payloads.validate payloadType
            let manifest = Payloads.manifest payloadType
            typesByManifest.Add(manifest, payloadType)
            manifests.Add(payloadType, manifest)

    let rec findType (payloadType: Type) =
        match manifests.TryGetValue(payloadType) with
        | true, _ -> payloadType
        | false, _ when not (isNull payloadType.BaseType) -> findType (nonNull payloadType.BaseType)
        | false, _ -> raise (SerializationException($"F# workflow serializer has no binding for [{payloadType}]."))

    override _.Identifier = 22562
    override _.Manifest(value) = manifests[findType (value.GetType())]
    override _.ToBinary(value) = JsonSerializer.SerializeToUtf8Bytes(value, findType (value.GetType()), Payloads.options)

    override _.FromBinary(bytes: byte array, manifest: string) =
        match typesByManifest.TryGetValue(manifest) with
        | true, payloadType -> JsonSerializer.Deserialize(ReadOnlySpan<byte>(bytes), payloadType, Payloads.options)
        | false, _ -> raise (SerializationException($"Unknown F# workflow payload manifest [{manifest}]."))

[<AutoOpen>]
module WorkflowHosting =
    let private registrations = ConditionalWeakTable<AkkaConfigurationBuilder, HashSet<Type>>()

    type AkkaConfigurationBuilder with
        /// Hosts an F# workflow and binds its declared payloads. List extra F# call payload types together.
        [<Obsolete("Durable await is removed in 0.2.0-beta.1. Use step workflows.")>]
        member builder.WithFSharpWorkflow
            (workflow: WorkflowType<'Input, 'Signal, 'Outcome>, ?callPayloads: Type array,
             ?sharding: ShardedHosting, ?options: EntityOptions) =
            let mutable types = Unchecked.defaultof<HashSet<Type>>
            if not (registrations.TryGetValue(builder, &types)) then
                let payloadTypes = HashSet<Type>()
                registrations.Add(builder, payloadTypes)
                types <- payloadTypes
                builder.WithCustomSerializer(Func<ExtendedActorSystem, SerializerDetails>(fun system ->
                    let bound = Seq.toArray payloadTypes
                    SerializerDetails.Create("durable-fsharp-json", PayloadSerializer(system, bound), ImmutableHashSet.CreateRange(bound))))
                |> ignore

            let roots = [| typeof<'Input>; typeof<'Signal>; typeof<'Outcome> |]
            roots
            |> Array.filter Payloads.isPayload
            |> types.UnionWith
            callPayloads |> Option.iter types.UnionWith
            Akka.Durable.WorkflowHosting.Host(builder, workflow, Option.toObj sharding, Option.toObj options,
                Func<Type, bool>(Payloads.isSignalUnion), Func<Type, bool>(Payloads.isPayload))
