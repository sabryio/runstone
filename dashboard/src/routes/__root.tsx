import { NotFound } from "@/components/shared/not-found";
import type { QueryClient } from "@tanstack/react-query";
import {
  ErrorComponent,
  Outlet,
  createRootRouteWithContext,
} from "@tanstack/react-router";
import * as React from "react";

interface RouterAppContext {
  queryClient: QueryClient;
}

export const Route = createRootRouteWithContext<RouterAppContext>()({
  component: RootComponent,
  notFoundComponent: NotFound,
  errorComponent: ({ error }) => {
    return (
      <div className="flex h-screen items-center justify-center">
        <ErrorComponent error={error} />
      </div>
    );
  },
});

function RootComponent() {
  return (
    <React.Fragment>
      <Outlet />
    </React.Fragment>
  );
}
