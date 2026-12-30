use std::{
    collections::HashMap,
    ffi::{CStr, c_int, c_void},
    path::Path,
    sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard},
};

use common_error::{DaftError, DaftResult};
use daft_ai::provider::ProviderRef;
use daft_catalog::{Bindings, CatalogRef, Identifier, LookupMode, TableRef, TableSource, View};
use daft_dsl::functions::AggFnHandle;
use daft_ext::abi::{FFI_AggregateFunction, FFI_ScalarFunction, FFI_SessionContext};
use daft_ext_internal::module::ModuleHandle;
use uuid::Uuid;

use crate::{
    ScalarFunction, ambiguous_identifier_err,
    error::CatalogResult,
    obj_already_exists_err, obj_not_found_err,
    options::{IdentifierMode, Options},
    unsupported_err,
};

/// Session holds all state for query planning and execution (e.g. connection).
#[cfg_attr(debug_assertions, derive(Debug))]
pub struct Session {
    /// Session state for interior mutability
    state: Arc<RwLock<SessionState>>,
}

/// Session state is to be kept internal, consider a builder.
#[derive(Clone)]
#[cfg_attr(debug_assertions, derive(Debug))]
struct SessionState {
    /// Session identifier
    _id: String,
    /// Session options i.e. curr_catalog and curr_schema.
    options: Options,
    /// Bindings for the attached catalogs.
    catalogs: Bindings<CatalogRef>,
    /// Bindings for the attached providers.
    providers: Bindings<ProviderRef>,
    /// Bindings for the attached tables.
    tables: Bindings<TableRef>,
    /// Session-scoped functions (Python UDFs and native extension functions).
    functions: Bindings<ScalarFunction>,
    /// Session-scoped aggregate functions (native extension UDAFs).
    agg_functions: Bindings<AggFnHandle>,
}

/// Where a catalog table lives, as the session resolved its name.
#[derive(Clone)]
#[cfg_attr(debug_assertions, derive(Debug))]
pub struct TableLocation {
    /// The alias the catalog is attached under.
    pub alias: String,
    pub catalog: CatalogRef,
    /// The table's identifier within the catalog.
    pub ident: Identifier,
}

impl TableLocation {
    /// The alias-qualified name, which resolves to this table in any session
    /// that attached the catalog under the same alias.
    pub fn qualified_name(&self) -> String {
        self.ident.qualify([self.alias.clone()]).to_string()
    }
}

// TODO: Session should just use a Result not CatalogResult.
impl Session {
    /// Creates a session with a copy of this session's state.
    ///
    /// Unlike [`Self::clone_ref`], changes to the copy, such as its current
    /// catalog, are not visible to the original.
    pub fn fork(&self) -> Self {
        Self {
            state: Arc::new(RwLock::new(self.state().clone())),
        }
    }

    /// Returns the alias of the session's current catalog.
    pub fn current_catalog_alias(&self) -> Option<String> {
        self.state().options.curr_catalog.clone()
    }

    /// Creates a new session that shares the same underlying state with the original.
    ///
    /// This method creates a new `Session` instance that contains a clone of the `Arc`
    /// pointer to the same `RwLock<SessionState>`, but does not clone the state itself.
    /// This means that any changes to the state through either session will be visible
    /// to the other session.
    ///
    /// # Example
    ///
    /// ```no_run
    /// let original_session = Session::empty();
    /// // ... configure original_session ...
    ///
    /// // Create another session that shares state with the original
    /// let shared_session = original_session.clone_ref();
    ///
    /// // Changes through shared_session will be visible to original_session and vice versa
    /// ```
    pub fn clone_ref(&self) -> Self {
        Self {
            state: self.state.clone(),
        }
    }

    /// Creates a new empty session
    pub fn empty() -> Self {
        let state = SessionState {
            _id: Uuid::new_v4().to_string(),
            options: Options::default(),
            catalogs: Bindings::empty(),
            providers: Bindings::empty(),
            tables: Bindings::empty(),
            functions: Bindings::empty(),
            agg_functions: Bindings::empty(),
        };
        let state = RwLock::new(state);
        let state = Arc::new(state);
        Self { state }
    }

    /// Get an immutable reference to the state.
    fn state(&self) -> RwLockReadGuard<'_, SessionState> {
        self.state.read().unwrap()
    }

    /// Get a mutable reference to the state.
    fn state_mut(&self) -> RwLockWriteGuard<'_, SessionState> {
        self.state.write().unwrap()
    }

    /// Attaches a catalog to this session, err if already exists.
    pub fn attach_catalog(&self, catalog: CatalogRef, alias: String) -> CatalogResult<()> {
        if self.state().catalogs.contains(&alias) {
            obj_already_exists_err!("Catalog", &alias.into())
        }
        if self.state().catalogs.is_empty() {
            // use only catalog as the current catalog
            self.state_mut().options.curr_catalog = Some(alias.clone());
        }
        self.state_mut().catalogs.bind(alias, catalog);
        Ok(())
    }

    /// Attaches a function to this session. Does NOT err if it already exists.
    ///
    /// Accepts any type convertible to [`Function`], including
    /// `WrappedUDFClass` (Python UDFs) and `Arc<dyn ScalarFunctionFactory>` (native).
    pub fn attach_function(&self, name: impl Into<String>, function: impl Into<ScalarFunction>) {
        self.state_mut()
            .functions
            .bind(name.into(), function.into());
    }

    /// Attaches an aggregate function to this session. Does NOT err if it already exists.
    pub fn attach_aggregate_function(&self, name: impl Into<String>, handle: AggFnHandle) {
        self.state_mut().agg_functions.bind(name.into(), handle);
    }

    /// Returns an aggregate function by name, or None if not found.
    pub fn get_aggregate_function(&self, name: &str) -> CatalogResult<Option<AggFnHandle>> {
        self.state().get_aggregate_function(name)
    }

    /// Attaches a provider to this session, err if already exists.
    pub fn attach_provider(&self, provider: ProviderRef, alias: String) -> CatalogResult<()> {
        if self.state().providers.contains(&alias) {
            obj_already_exists_err!("Provider", &alias.into())
        }
        if self.state().providers.is_empty() {
            // if there are no current providers, then use this provider as the default.
            self.state_mut().options.curr_provider = Some(alias.clone());
        }
        self.state_mut().providers.bind(alias, provider);
        Ok(())
    }

    /// Attaches a table to this session, err if already exists.
    pub fn attach_table(&self, table: TableRef, alias: impl Into<String>) -> CatalogResult<()> {
        let alias: String = alias.into();
        if self.state().tables.contains(&alias) {
            obj_already_exists_err!("Table", &alias.into())
        }
        self.state_mut().tables.bind(alias, table);
        Ok(())
    }

    /// Creates a temp table scoped to this session from an existing view.
    ///
    /// TODO feat: consider making a CreateTableSource object for more complicated options.
    ///
    /// ```text
    /// CREATE [OR REPLACE] TEMP TABLE [IF NOT EXISTS] <name> <source>;
    /// ```
    pub fn create_temp_table(
        &self,
        name: impl Into<String>,
        source: &TableSource,
        replace: bool,
    ) -> CatalogResult<TableRef> {
        let name: String = name.into();
        if !replace && self.state().tables.contains(&name) {
            obj_already_exists_err!("Temporary table", &name.into())
        }
        // DataFrame registrations bind a view without evaluating its plan.
        let table = match source {
            TableSource::Schema(_) => unsupported_err!("temporary table with schema"),
            TableSource::View(plan) => Arc::new(View::new(&name, plan.clone())),
        };
        self.state_mut().tables.bind(name, table.clone());
        Ok(table)
    }

    /// Binds a lazy session view for CREATE [OR REPLACE] VIEW.
    ///
    /// OR REPLACE rebinds another view. It never replaces a table that holds
    /// rows, such as the result of CREATE TEMP TABLE.
    pub fn create_view(
        &self,
        name: impl Into<String>,
        query: daft_logical_plan::LogicalPlanRef,
        replace: bool,
    ) -> CatalogResult<()> {
        let name: String = name.into();
        let mut state = self.state_mut();
        if let Some(existing) = state.tables.lookup(&name, LookupMode::Sensitive).first() {
            if !replace {
                obj_already_exists_err!("Temporary table", &name.into())
            }
            if !existing.is_view() {
                unsupported_err!(
                    "Cannot replace {name} with a view because it is a table, not a view"
                )
            }
        }
        let view = Arc::new(View::new(&name, query));
        state.tables.bind(name, view);
        Ok(())
    }

    /// Evaluate the plan before publishing a mutable session table.
    #[cfg(feature = "python")]
    pub fn materialize_temp_table(
        &self,
        name: &str,
        query: daft_logical_plan::LogicalPlanRef,
        if_not_exists: bool,
    ) -> CatalogResult<()> {
        use daft_catalog::{MemoryTable, Table};
        if self.state().tables.contains(name) {
            if if_not_exists {
                return Ok(());
            }
            obj_already_exists_err!("Temporary table", &name.into())
        }
        let table = MemoryTable::new(name.to_string(), query.schema())?;
        table.overwrite(query.into(), Default::default())?;
        self.attach_table(Arc::new(table), name)
    }

    /// Returns the session's current catalog.
    pub fn current_catalog(&self) -> CatalogResult<Option<CatalogRef>> {
        if let Some(catalog) = &self.state().options.curr_catalog {
            self.get_catalog(catalog).map(Some)
        } else {
            Ok(None)
        }
    }

    /// Returns the session's current namespace.
    pub fn current_namespace(&self) -> CatalogResult<Option<Vec<String>>> {
        Ok(self.state().options.curr_namespace.clone())
    }

    /// Returns the session's current provider.
    pub fn current_provider(&self) -> CatalogResult<Option<ProviderRef>> {
        if let Some(provider) = &self.state().options.curr_provider {
            self.get_provider(provider).map(Some)
        } else {
            Ok(None)
        }
    }

    /// Returns the session's current model.
    pub fn current_model(&self) -> CatalogResult<Option<String>> {
        Ok(self.state().options.curr_model.clone())
    }

    /// Detaches a table from this session, err if does not exist.
    pub fn detach_table(&self, alias: &str) -> CatalogResult<()> {
        if !self.state().tables.contains(alias) {
            obj_not_found_err!("Table", &alias.into())
        }
        self.state_mut().tables.remove(alias);
        Ok(())
    }

    /// Detaches a catalog from this session, err if does not exist.
    pub fn detach_catalog(&self, alias: &str) -> CatalogResult<()> {
        if !self.state().catalogs.contains(alias) {
            obj_not_found_err!("Catalog", &alias.into())
        }
        self.state_mut().catalogs.remove(alias);
        // cleanup session state
        if self.state().catalogs.is_empty() {
            self.set_catalog(None)?;
        }
        Ok(())
    }

    /// Detaches a function from this session. This does NOT err if it does not exist.
    pub fn detach_function(&self, name: &str) -> CatalogResult<()> {
        self.state_mut().functions.remove(name);
        Ok(())
    }

    /// Detaches a provider from this session, err if does not exist.
    pub fn detach_provider(&self, alias: &str) -> CatalogResult<()> {
        if !self.state().providers.contains(alias) {
            obj_not_found_err!("Provider", &alias.into())
        }
        self.state_mut().providers.remove(alias);
        // cleanup session state
        if self.state().providers.is_empty() {
            self.set_provider(None)?;
        }
        Ok(())
    }

    /// Returns the catalog or an object not found error.
    pub fn get_catalog(&self, name: &str) -> CatalogResult<CatalogRef> {
        if let Some(catalog) = self.state().get_attached_catalog(name)? {
            Ok(catalog.clone())
        } else {
            obj_not_found_err!("Catalog", &name.into())
        }
    }

    /// Returns the function or an object not found error.
    ///
    /// Resolution rules
    ///   Rule 0: check session-scoped functions by the unqualified name.
    ///   Rule 1: try to resolve using the current catalog and current namespace.
    ///   Rule 2: try to resolve as namespace-qualified using the current catalog.
    ///   Rule 3: try to resolve as catalog-qualified (first part of the identifier).
    pub fn get_function(&self, ident: &Identifier) -> CatalogResult<ScalarFunction> {
        use daft_catalog::error::CatalogError;

        // Rule 0: check session-scoped functions by the unqualified name.
        if !ident.has_qualifier()
            && let Some(func) = self.state().get_function(ident.name())?
        {
            return Ok(func);
        }

        // Use session state, but error if there's no catalog and the function was not session-scoped.
        let curr_catalog = match self.current_catalog()? {
            Some(catalog) => catalog,
            None => obj_not_found_err!("Function", ident),
        };
        let curr_namespace = self.current_namespace()?;

        // Helper: try a catalog lookup, returning Ok(None) on not-found/unsupported errors.
        let try_get = |catalog: &dyn daft_catalog::Catalog,
                       ident: &daft_catalog::Identifier|
         -> CatalogResult<Option<daft_catalog::FunctionRef>> {
            match catalog.get_function(ident) {
                Ok(func) => Ok(Some(func)),
                Err(CatalogError::ObjectNotFound { .. } | CatalogError::Unsupported { .. }) => {
                    Ok(None)
                }
                Err(e) => Err(e),
            }
        };

        // Rule 1: try to resolve using the current catalog and current namespace.
        if let Some(qualifier) = curr_namespace {
            let qualified_ident = ident.qualify(qualifier);
            if let Some(func_ref) = try_get(curr_catalog.as_ref(), &qualified_ident)? {
                return Ok(ScalarFunction::from_function_ref(&func_ref));
            }
        }

        // Rule 2: try to resolve as namespace-qualified using the current catalog.
        if let Some(func_ref) = try_get(curr_catalog.as_ref(), ident)? {
            return Ok(ScalarFunction::from_function_ref(&func_ref));
        }

        // Rule 3: try to resolve as catalog-qualified.
        if ident.has_qualifier()
            && let Ok(catalog) = self.get_catalog(ident.get(0))
        {
            let ident = ident.drop(1);
            if let Some(func_ref) = try_get(catalog.as_ref(), &ident)? {
                return Ok(ScalarFunction::from_function_ref(&func_ref));
            }
        }

        obj_not_found_err!("Function", ident)
    }

    /// Returns the provider or an object not found error.
    pub fn get_provider(&self, name: &str) -> CatalogResult<ProviderRef> {
        if let Some(provider) = self.state().get_attached_provider(name)? {
            Ok(provider.clone())
        } else {
            obj_not_found_err!("Provider", &name.into())
        }
    }

    /// Returns the table or an object not found error.
    ///
    /// Resolution rules
    ///   Rule 0: an unqualified name first matches the session's temporary tables.
    ///   Rules 1-3: the first of [`Self::table_candidates`] that holds the table.
    pub fn get_table(&self, name: &Identifier) -> CatalogResult<TableRef> {
        Ok(self.locate_table(name)?.0)
    }

    /// Returns the table as [`Self::get_table`] does, with its catalog location.
    ///
    /// The location is `None` for a temporary table or view, which no catalog holds.
    pub fn locate_table(
        &self,
        name: &Identifier,
    ) -> CatalogResult<(TableRef, Option<TableLocation>)> {
        self.locate_table_among(name, &HashMap::new())
    }

    /// As [`Self::locate_table`], for a caller that already holds catalog tables.
    ///
    /// `held` is keyed by alias-qualified name. A name that resolves to one of
    /// them returns it, without asking its catalog whether it exists or
    /// loading it again.
    pub fn locate_table_among(
        &self,
        name: &Identifier,
        held: &HashMap<String, TableRef>,
    ) -> CatalogResult<(TableRef, Option<TableLocation>)> {
        use daft_catalog::error::CatalogError;

        if !name.has_qualifier()
            && let Some(view) = self.state().get_attached_table(name.name())?
        {
            return Ok((view, None));
        }
        for location in self.table_candidates(name)? {
            if let Some(table) = held.get(&location.qualified_name()) {
                return Ok((table.clone(), Some(location)));
            }
            // A catalog that returns the table holds it. Asking first whether it
            // does costs a second lookup of the same name for every table a
            // statement reads.
            match location.catalog.get_table(&location.ident) {
                Ok(table) => return Ok((table, Some(location))),
                Err(CatalogError::ObjectNotFound { .. }) => {}
                // Not every catalog reports a missing table as not found.
                Err(err) => {
                    if location.catalog.has_table(&location.ident)? {
                        return Err(err);
                    }
                }
            }
        }
        obj_not_found_err!("Table", name)
    }

    /// Returns where CREATE TABLE puts `name`, and whether the name already denotes a table.
    ///
    /// An unqualified name goes to the current catalog and namespace. A qualified
    /// name goes to the catalog its first part names, or else to the current
    /// catalog. The name already denotes a table when [`Self::get_table`] finds
    /// one, at the target or at a location it searches earlier. Creating the table
    /// anyway would leave later reads and inserts on that other table.
    pub fn create_table_target(
        &self,
        name: &Identifier,
    ) -> CatalogResult<(CatalogRef, Identifier, bool)> {
        // A temporary table shadows any catalog table created under the same name.
        let shadowed =
            !name.has_qualifier() && self.state().get_attached_table(name.name())?.is_some();
        let mut candidates = self.table_candidates(name)?;
        if name.len() >= 3 && self.state().get_attached_catalog(name.get(0))?.is_none() {
            obj_not_found_err!("Catalog", &name.get(0).into())
        }
        if candidates.is_empty() {
            unsupported_err!(
                "Cannot create a table without a current catalog. Use 'USE <catalog>' or provide a catalog-qualified name."
            )
        }
        // A qualified name targets the last candidate, an unqualified name the first.
        if !name.has_qualifier() {
            candidates.truncate(1);
        }
        let mut exists = shadowed;
        for location in &candidates {
            exists = exists || location.catalog.has_table(&location.ident)?;
        }
        let location = candidates.pop().expect("candidates is not empty");
        Ok((location.catalog, location.ident, exists))
    }

    /// Catalog locations that `name` can denote, in the order they are searched.
    ///
    ///   Rule 1: the current catalog, below the current namespace.
    ///   Rule 2: the current catalog, with the name as written.
    ///   Rule 3: the catalog named by the first part of a qualified name.
    fn table_candidates(&self, name: &Identifier) -> CatalogResult<Vec<TableLocation>> {
        let mut candidates = vec![];
        if let Some(alias) = self.current_catalog_alias() {
            let catalog = self.get_catalog(&alias)?;
            if let Some(namespace) = self.current_namespace()?
                && !namespace.is_empty()
            {
                candidates.push(TableLocation {
                    alias: alias.clone(),
                    catalog: catalog.clone(),
                    ident: name.qualify(namespace),
                });
            }
            candidates.push(TableLocation {
                alias,
                catalog,
                ident: name.clone(),
            });
        }
        if name.has_qualifier()
            && let Ok(catalog) = self.get_catalog(name.get(0))
        {
            candidates.push(TableLocation {
                alias: name.get(0).to_string(),
                catalog,
                ident: name.drop(1),
            });
        }
        Ok(candidates)
    }

    /// Returns true iff the session has access to a matching catalog.
    pub fn has_catalog(&self, name: &str) -> bool {
        self.state().catalogs.contains(name)
    }

    /// Returns true iff the session has access to a matching provider.
    pub fn has_provider(&self, name: &str) -> bool {
        self.state().providers.contains(name)
    }

    /// Returns true iff the session has access to a matching table.
    pub fn has_table(&self, name: &Identifier) -> bool {
        self.get_table(name).is_ok()
    }

    /// Lists all catalogs matching the pattern.
    pub fn list_catalogs(&self, pattern: Option<&str>) -> CatalogResult<Vec<String>> {
        Ok(self.state().catalogs.list(pattern))
    }

    /// Lists all namespaces visible to the session, mirroring [`Self::list_tables`]'s resolution:
    /// - Rule 3: `<catalog>.<rest>` dispatches exclusively to that attached catalog.
    /// - Otherwise: namespaces in the current catalog (none if no catalog is set).
    pub fn list_namespaces(&self, pattern: Option<&str>) -> CatalogResult<Vec<Identifier>> {
        if let Some(p) = pattern
            && let Some((head, rest)) = p.split_once('.')
            && self.has_catalog(head)
        {
            let inner = (!rest.is_empty()).then_some(rest);
            return Ok(self
                .get_catalog(head)?
                .list_namespaces(inner)?
                .into_iter()
                .map(|id| id.qualify([head.to_string()]))
                .collect());
        }

        let Some(alias) = self.state().options.curr_catalog.clone() else {
            return Ok(vec![]);
        };
        Ok(self
            .get_catalog(&alias)?
            .list_namespaces(pattern)?
            .into_iter()
            .map(|id| id.qualify([alias.clone()]))
            .collect())
    }

    /// Lists all tables visible to the session, mirroring [`Self::get_table`]'s resolution rules:
    /// - Rule 0: session-level temp tables.
    /// - Rules 1+2: current catalog, narrowed to the current namespace when set.
    /// - Rule 3: `<catalog>.<rest>` dispatches exclusively to that attached catalog.
    pub fn list_tables(&self, pattern: Option<&str>) -> CatalogResult<Vec<Identifier>> {
        if let Some(p) = pattern
            && let Some((head, rest)) = p.split_once('.')
            && self.has_catalog(head)
        {
            let inner = (!rest.is_empty()).then_some(rest);
            return Ok(self
                .get_catalog(head)?
                .list_tables(inner)?
                .into_iter()
                .map(|id| id.qualify([head.to_string()]))
                .collect());
        }

        let mut out: Vec<Identifier> = self
            .state()
            .tables
            .list(pattern)
            .into_iter()
            .map(Identifier::simple)
            .collect();

        // Qualify with the session alias so identifiers round-trip through `get_table`.
        let curr_alias = self.state().options.curr_catalog.clone();
        if let Some(alias) = curr_alias {
            let catalog = self.get_catalog(&alias)?;
            let forwarded =
                forward_pattern_with_namespace(pattern, self.current_namespace()?.as_deref());
            out.extend(
                catalog
                    .list_tables(forwarded.as_deref())?
                    .into_iter()
                    .map(|id| id.qualify([alias.clone()])),
            );
        }

        Ok(out)
    }

    /// Sets the current_catalog.
    pub fn set_catalog(&self, ident: Option<&str>) -> CatalogResult<()> {
        if let Some(ident) = ident {
            if !self.has_catalog(ident) {
                obj_not_found_err!("Catalog", &ident.into())
            }
            self.state_mut().options.curr_catalog = Some(ident.to_string());
        } else {
            self.state_mut().options.curr_catalog = None;
        }
        Ok(())
    }

    /// Sets the current_namespace.
    pub fn set_namespace(&self, ident: Option<&Identifier>) -> CatalogResult<()> {
        if let Some(ident) = ident {
            self.state_mut().options.curr_namespace = Some(ident.clone().path());
        } else {
            self.state_mut().options.curr_namespace = None;
        }
        Ok(())
    }

    /// Sets the current_provider session property.
    pub fn set_provider(&self, ident: Option<&str>) -> CatalogResult<()> {
        if let Some(ident) = ident {
            self.state_mut().options.curr_provider = Some(ident.to_string());
        } else {
            self.state_mut().options.curr_provider = None;
        }
        Ok(())
    }

    /// Sets the current_model session property.
    pub fn set_model(&self, ident: Option<&str>) -> CatalogResult<()> {
        if let Some(ident) = ident {
            self.state_mut().options.curr_model = Some(ident.to_string());
        } else {
            self.state_mut().options.curr_model = None;
        }
        Ok(())
    }

    /// Load an extension module from a shared library and initialize it.
    ///
    /// This validates the ABI version, calls the module's `init` function
    /// with a session context, and registers any functions the module defines.
    pub fn load_and_init_extension(&self, path: &Path) -> DaftResult<()> {
        let module = daft_ext_internal::module::load_module(path)?;

        struct InitCtx {
            session: *const Session,
            module: Arc<ModuleHandle>,
            /// Set by a callback when registering a function/aggregate fails;
            /// callbacks return non-zero to short-circuit init, and the caller
            /// surfaces this error in preference to the bare init rc.
            error: Option<DaftError>,
        }

        unsafe extern "C" fn define_function_cb(
            ctx: *mut c_void,
            ffi: FFI_ScalarFunction,
        ) -> c_int {
            let init_ctx = unsafe { &mut *ctx.cast::<InitCtx>() };
            let name_ptr = unsafe { (ffi.name)(ffi.ctx) };
            let name = unsafe { CStr::from_ptr(name_ptr) }
                .to_str()
                .unwrap_or("unknown")
                .to_string();
            let factory = match daft_ext_internal::function::into_scalar_function_factory(
                ffi,
                init_ctx.module.clone(),
            ) {
                Ok(f) => f,
                Err(e) => {
                    init_ctx.error = Some(e);
                    return 1;
                }
            };
            let session = unsafe { &*init_ctx.session };
            session.attach_function(name, factory);
            0
        }

        unsafe extern "C" fn define_aggregate_function_cb(
            ctx: *mut c_void,
            ffi: FFI_AggregateFunction,
        ) -> c_int {
            let init_ctx = unsafe { &mut *ctx.cast::<InitCtx>() };
            let name_ptr = unsafe { (ffi.name)(ffi.ctx) };
            let name = unsafe { CStr::from_ptr(name_ptr) }
                .to_str()
                .unwrap_or("unknown")
                .to_string();
            let handle = match daft_ext_internal::aggregate::into_aggregate_fn_handle(
                ffi,
                init_ctx.module.clone(),
            ) {
                Ok(h) => h,
                Err(e) => {
                    init_ctx.error = Some(e);
                    return 1;
                }
            };
            let session = unsafe { &*init_ctx.session };
            session.attach_aggregate_function(name, handle);
            0
        }

        let mut init_ctx = InitCtx {
            session: std::ptr::from_ref::<Self>(self),
            module: module.clone(),
            error: None,
        };

        let mut ffi_ctx = FFI_SessionContext {
            ctx: (&raw mut init_ctx).cast::<c_void>(),
            define_function: define_function_cb,
            define_aggregate_function: define_aggregate_function_cb,
        };

        let rc = unsafe { (module.ffi_module().init)(&raw mut ffi_ctx) };
        if let Some(e) = init_ctx.error {
            return Err(e);
        }
        if rc != 0 {
            return Err(DaftError::InternalError(format!(
                "extension init failed with code {rc}"
            )));
        }

        Ok(())
    }

    /// Returns an identifier normalization function based upon the session options.
    pub fn normalizer(&self) -> impl Fn(&str) -> String {
        match self.state().options.identifier_mode {
            IdentifierMode::Insensitive => str::to_string,
            IdentifierMode::Sensitive => str::to_string,
            IdentifierMode::Normalize => str::to_lowercase,
        }
    }
}

impl SessionState {
    /// Get an attached catalog by name using the session's identifier mode.
    pub fn get_attached_catalog(&self, name: &str) -> CatalogResult<Option<CatalogRef>> {
        match self.catalogs.lookup(name, self.options.lookup_mode()) {
            catalogs if catalogs.is_empty() => Ok(None),
            catalogs if catalogs.len() == 1 => Ok(Some(catalogs[0].clone())),
            catalogs => ambiguous_identifier_err!("Catalog", catalogs.iter().map(|c| c.name())),
        }
    }

    /// Get an attached provider by name using the session's identifier mode.
    pub fn get_attached_provider(&self, name: &str) -> CatalogResult<Option<ProviderRef>> {
        match self.providers.lookup(name, self.options.lookup_mode()) {
            providers if providers.is_empty() => Ok(None),
            providers if providers.len() == 1 => Ok(Some(providers[0].clone())),
            providers => ambiguous_identifier_err!("Provider", providers.iter().map(|p| p.name())),
        }
    }

    /// Get an attached table by name using the session's identifier mode.
    pub fn get_attached_table(&self, name: &str) -> CatalogResult<Option<TableRef>> {
        match self.tables.lookup(name, self.options.lookup_mode()) {
            tables if tables.is_empty() => Ok(None),
            tables if tables.len() == 1 => Ok(Some(tables[0].clone())),
            tables => ambiguous_identifier_err!("Table", tables.iter().map(|t| t.name())),
        }
    }

    pub fn get_function(&self, name: &str) -> CatalogResult<Option<ScalarFunction>> {
        // Functions always use case-insensitive lookup (SQL convention).
        match self.functions.lookup(name, LookupMode::Insensitive) {
            fns if fns.is_empty() => Ok(None),
            fns if fns.len() == 1 => Ok(Some(fns[0].clone())),
            fns => {
                let names = fns.iter().filter_map(|f| f.name().ok());
                ambiguous_identifier_err!("Function", names)
            }
        }
    }

    pub fn get_aggregate_function(&self, name: &str) -> CatalogResult<Option<AggFnHandle>> {
        match self.agg_functions.lookup(name, LookupMode::Insensitive) {
            fns if fns.is_empty() => Ok(None),
            fns if fns.len() == 1 => Ok(Some(fns[0].clone())),
            fns => {
                let names = fns.iter().map(|f| f.name().to_string());
                ambiguous_identifier_err!("Aggregate function", names)
            }
        }
    }
}

impl Default for Session {
    fn default() -> Self {
        Self::empty()
    }
}

/// Pass `pattern` through, or narrow to `<namespace>.%` when only a namespace is set.
fn forward_pattern_with_namespace(
    pattern: Option<&str>,
    namespace: Option<&[String]>,
) -> Option<String> {
    if let Some(p) = pattern {
        Some(p.to_string())
    } else {
        namespace
            .filter(|ns| !ns.is_empty())
            .map(|ns| format!("{}.%", ns.join(".")))
    }
}

/// Migrated from daft-catalog DaftMetaCatalog tests
#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use daft_catalog::View;
    use daft_core::prelude::*;
    use daft_logical_plan::{
        ClusteringSpec, LogicalPlan, LogicalPlanBuilder, LogicalPlanRef, SourceInfo, ops::Source,
        source_info::PlaceHolderInfo,
    };

    use super::*;

    fn mock_plan() -> LogicalPlanRef {
        let schema = Arc::new(Schema::new(vec![
            Field::new("text", DataType::Utf8),
            Field::new("id", DataType::Int32),
        ]));
        LogicalPlan::Source(Source::new(
            schema.clone(),
            Arc::new(SourceInfo::PlaceHolder(PlaceHolderInfo {
                source_schema: schema,
                clustering_spec: Arc::new(ClusteringSpec::unknown(0)),
            })),
        ))
        .arced()
    }

    #[test]
    fn test_attach_table() {
        let sess = Session::empty();
        let plan = LogicalPlanBuilder::from(mock_plan());
        let view = Arc::new(View::new("view", plan));

        // Register a table
        assert!(sess.attach_table(view, "test_table").is_ok());
    }

    #[test]
    fn test_get_table() {
        let sess = Session::empty();
        let plan = LogicalPlanBuilder::from(mock_plan());
        let view = Arc::new(View::new("view", plan));

        sess.attach_table(view, "test_table")
            .expect("failed to attach table");

        assert!(sess.get_table(&Identifier::simple("test_table")).is_ok());
        assert!(
            sess.get_table(&Identifier::simple("non_existent_table"))
                .is_err()
        );
    }

    /// A minimal ScalarFunctionFactory for testing.
    struct MockFunctionFactory(&'static str);

    impl daft_dsl::functions::ScalarFunctionFactory for MockFunctionFactory {
        fn name(&self) -> &'static str {
            self.0
        }

        fn get_function(
            &self,
            _args: daft_dsl::functions::FunctionArgs<daft_dsl::ExprRef>,
            _schema: &Schema,
        ) -> common_error::DaftResult<daft_dsl::functions::BuiltinScalarFnVariant> {
            Err(common_error::DaftError::ValueError(
                "mock: not callable".into(),
            ))
        }
    }

    fn mock_factory(name: &'static str) -> Arc<dyn daft_dsl::functions::ScalarFunctionFactory> {
        Arc::new(MockFunctionFactory(name))
    }

    #[test]
    fn test_session_function_isolation() {
        let session_a = Session::empty();
        let session_b = Session::empty();

        session_a.attach_function("my_ext_fn", mock_factory("my_ext_fn"));

        // Session A can see it; session B cannot.
        let ident = daft_catalog::Identifier::simple("my_ext_fn");
        assert!(matches!(
            session_a.get_function(&ident),
            Ok(ScalarFunction::Native(_))
        ));
        assert!(session_b.get_function(&ident).is_err());
    }

    #[test]
    fn test_detach_function() {
        let sess = Session::empty();
        sess.attach_function("temp_fn", mock_factory("temp_fn"));

        let ident = daft_catalog::Identifier::simple("temp_fn");
        assert!(sess.get_function(&ident).is_ok());
        sess.detach_function("temp_fn").unwrap();
        assert!(sess.get_function(&ident).is_err());
    }

    // ── Aggregate function tests ────────────────────────────────────────

    mod agg_tests {
        use std::sync::Arc;

        use common_error::DaftResult;
        use daft_core::prelude::*;
        use daft_dsl::functions::{AggFn, AggFnHandle, State};

        use super::*;

        #[derive(serde::Serialize, serde::Deserialize)]
        struct MockAgg;

        #[typetag::serde(name = "MockAgg")]
        #[allow(clippy::unnecessary_literal_bound)]
        impl AggFn for MockAgg {
            fn name(&self) -> &str {
                "mock_agg"
            }
            fn return_dtype(&self, _: &[DataType]) -> DaftResult<DataType> {
                Ok(DataType::Int32)
            }
            fn state_fields(&self, _: &[Field]) -> DaftResult<Vec<Field>> {
                Ok(vec![Field::new("acc", DataType::Int32)])
            }
            fn call_agg_block(&self, _: Vec<Series>) -> DaftResult<Vec<State>> {
                unimplemented!()
            }
            fn call_agg_combine(&self, _: Vec<Series>) -> DaftResult<Vec<State>> {
                unimplemented!()
            }
            fn call_agg_finalize(&self, _: Vec<State>) -> DaftResult<State> {
                unimplemented!()
            }
        }

        fn mock_agg_handle() -> AggFnHandle {
            AggFnHandle::new(Arc::new(MockAgg))
        }

        #[test]
        fn test_attach_and_get_aggregate_function() {
            let sess = Session::empty();
            sess.attach_aggregate_function("mock_agg", mock_agg_handle());

            let result = sess.get_aggregate_function("mock_agg").unwrap();
            assert!(result.is_some());
            assert_eq!(result.unwrap().name(), "mock_agg");
        }

        #[test]
        fn test_get_aggregate_function_not_found() {
            let sess = Session::empty();
            let result = sess.get_aggregate_function("nonexistent").unwrap();
            assert!(result.is_none());
        }

        #[test]
        fn test_aggregate_session_isolation() {
            let sess_a = Session::empty();
            let sess_b = Session::empty();

            sess_a.attach_aggregate_function("my_agg", mock_agg_handle());

            assert!(sess_a.get_aggregate_function("my_agg").unwrap().is_some());
            assert!(sess_b.get_aggregate_function("my_agg").unwrap().is_none());
        }
    }
}
