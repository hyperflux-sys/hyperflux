(function_item name: (identifier) @name) @function
(function_signature_item name: (identifier) @name) @function
(struct_item name: (type_identifier) @name) @struct
(union_item name: (type_identifier) @name) @union
(enum_item name: (type_identifier) @name) @enum
(enum_variant name: (identifier) @name) @enumerator
(trait_item name: (type_identifier) @name) @trait
(type_item name: (type_identifier) @name) @alias
(associated_type name: (type_identifier) @name) @alias
(mod_item name: (identifier) @name body: (_)) @module
(macro_definition name: (identifier) @name) @macro
(const_item name: (identifier) @name) @constant
(static_item name: (identifier) @name) @variable
(impl_item type: [
  (type_identifier) @name
  (generic_type type: (type_identifier) @name)
]) @impl
